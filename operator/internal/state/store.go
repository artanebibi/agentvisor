package state

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type table struct {
	kind, name, task string
	key              []string
}

var tables = []table{
	{"task_definition", "task_definition", "task_id", []string{"task_id"}},
	{"checkpoint", "checkpoints", "thread_id", []string{"thread_id", "checkpoint_ns", "checkpoint_id"}},
	{"blob", "checkpoint_blobs", "thread_id", []string{"thread_id", "checkpoint_ns", "channel", "version"}},
	{"checkpoint_write", "checkpoint_writes", "thread_id", []string{"thread_id", "checkpoint_ns", "checkpoint_id", "task_id", "idx"}},
	{"tool_journal", "tool_journal", "task_id", []string{"task_id", "scope", "step", "tool_name", "args_hash", "occurrence"}},
	{"llm_journal", "llm_journal", "task_id", []string{"task_id", "scope", "step", "call_index"}},
	{"workspace_file", "workspace_file", "task_id", []string{"task_id", "path"}},
}

const leaseExpired = "AV002"

var ErrNotSource = errors.New("another cluster owns the task")

type GapError struct{ Applied *int64 }

func (e *GapError) Error() string {
	if e.Applied == nil {
		return "there is no copy of the task yet"
	}
	return fmt.Sprintf("the copy has only reached row %d", *e.Applied)
}

func IsLeaseExpired(err error) bool {
	var refused *pgconn.PgError
	return errors.As(err, &refused) && refused.Code == leaseExpired
}

type Change struct {
	Seq     int64  `json:"seq,omitempty"`
	Kind    string `json:"kind"`
	Deleted bool   `json:"deleted,omitempty"`
	Payload string `json:"payload"`
}

type Task struct {
	ID    string
	Epoch int64
	Last  int64
	Acked *int64
}

func (t Task) Lag() int64 {
	if t.Acked == nil {
		return t.Last
	}
	return t.Last - *t.Acked
}

type Checksum struct {
	Rows int64  `json:"rows"`
	MD5  string `json:"md5"`
}

type Summary struct {
	Seq    *int64              `json:"seq"`
	Tables map[string]Checksum `json:"tables"`
}

type Store struct{ pool *pgxpool.Pool }

func Open(ctx context.Context, url string) (*Store, error) {
	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	config.ConnConfig.RuntimeParams["timezone"] = "UTC"
	config.ConnConfig.RuntimeParams["bytea_output"] = "hex"
	pool, err := pgxpool.NewWithConfig(ctx, config)
	return &Store{pool}, err
}

func (s *Store) Close() { s.pool.Close() }

func (s *Store) Register(ctx context.Context, task, definition string) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		epoch, err := ownerEpoch(ctx, tx, task)
		if err != nil {
			return err
		}
		if err := setEpoch(ctx, tx, epoch); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "INSERT INTO replicated_task (task_id) VALUES ($1) ON CONFLICT DO NOTHING", task); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO task_definition AS old (task_id, definition) VALUES ($1, $2)
			ON CONFLICT (task_id) DO UPDATE SET definition = EXCLUDED.definition, updated_at = now()
			WHERE old.definition::text <> EXCLUDED.definition::text`, task, definition)
		return err
	})
}

func (s *Store) Now(ctx context.Context) (time.Time, error) {
	var now time.Time
	err := s.pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now)
	return now, err
}

func (s *Store) SetLease(ctx context.Context, cluster string, until time.Time) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO cluster_lease (cluster, valid_until) VALUES ($1, $2)
		ON CONFLICT (only_row) DO UPDATE SET cluster = EXCLUDED.cluster, valid_until = EXCLUDED.valid_until`, cluster, until)
	return err
}

func (s *Store) GiveUp(ctx context.Context, task, owner string, epoch int64) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
			INSERT INTO task_owner AS old (task_id, epoch, owner_pod) VALUES ($1, $2, $3)
			ON CONFLICT (task_id) DO UPDATE SET epoch = EXCLUDED.epoch, owner_pod = EXCLUDED.owner_pod, claimed_at = now()
				WHERE old.epoch < EXCLUDED.epoch`, task, epoch, "cluster "+owner); err != nil {
			return err
		}
		return stopSending(ctx, tx, task)
	})
}

func (s *Store) Freeze(ctx context.Context, task string, epoch int64) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO task_owner AS old (task_id, epoch, owner_pod) VALUES ($1, $2, 'migration')
		ON CONFLICT (task_id) DO UPDATE SET epoch = EXCLUDED.epoch, owner_pod = EXCLUDED.owner_pod, claimed_at = now()
			WHERE old.epoch < EXCLUDED.epoch`, task, epoch)
	return err
}

func (s *Store) HandOver(ctx context.Context, task, to string) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var last int64
		var acked *int64
		err := tx.QueryRow(ctx, `
			SELECT last_seq, acked_seq FROM replicated_task LEFT JOIN outbox_ack USING (task_id)
			WHERE task_id = $1 FOR UPDATE OF replicated_task`, task).Scan(&last, &acked)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if acked == nil || *acked != last {
			return errors.New("the other cluster does not have every change")
		}
		if _, err := tx.Exec(ctx, "UPDATE task_owner SET owner_pod = $2 WHERE task_id = $1", task, "cluster "+to); err != nil {
			return err
		}
		if err := stopSending(ctx, tx, task); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO replica (task_id, source, applied_seq) VALUES ($1, $2, $3)
			ON CONFLICT (task_id) DO UPDATE
				SET source = EXCLUDED.source, applied_seq = EXCLUDED.applied_seq, updated_at = now()`, task, to, last)
		return err
	})
}

func (s *Store) Adopt(ctx context.Context, task string) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var applied int64
		err := tx.QueryRow(ctx, "DELETE FROM replica WHERE task_id = $1 RETURNING applied_seq", task).Scan(&applied)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "UPDATE task_owner SET owner_pod = 'adopted' WHERE task_id = $1", task); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "INSERT INTO replicated_task (task_id, last_seq) VALUES ($1, $2)", task, applied); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "INSERT INTO outbox_ack (task_id, acked_seq) VALUES ($1, $2)", task, applied)
		return err
	})
}

type Copy struct{ Task, Source string }

func (s *Store) Copies(ctx context.Context) ([]Copy, error) {
	rows, err := s.pool.Query(ctx, "SELECT task_id, source FROM replica")
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Copy])
}

func (s *Store) Definition(ctx context.Context, task string) (source, definition string, err error) {
	err = s.pool.QueryRow(ctx, `
		SELECT source, definition::text FROM replica JOIN task_definition USING (task_id) WHERE task_id = $1`, task).Scan(&source, &definition)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", nil
	}
	return source, definition, err
}

func (s *Store) Unregister(ctx context.Context, task string) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error { return stopSending(ctx, tx, task) })
}

func (s *Store) Replicated(ctx context.Context) ([]Task, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT task_id, coalesce(epoch, 0), last_seq, acked_seq
		FROM replicated_task LEFT JOIN task_owner USING (task_id) LEFT JOIN outbox_ack USING (task_id)`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Task])
}

func (s *Store) Outbox(ctx context.Context, task string, after int64, maxRows, maxBytes int) ([]Change, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT seq, kind, deleted, payload::text FROM (
			SELECT *, sum(octet_length(payload::text)) OVER (ORDER BY seq) - octet_length(payload::text) AS before
			FROM (SELECT * FROM outbox WHERE task_id = $1 AND seq > $2 ORDER BY seq LIMIT $3) found
		) sized WHERE before < $4 ORDER BY seq`, task, after, maxRows, maxBytes)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Change])
}

func (s *Store) Ack(ctx context.Context, task string, seq int64) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
			INSERT INTO outbox_ack (task_id, acked_seq) VALUES ($1, $2)
			ON CONFLICT (task_id) DO UPDATE SET acked_seq = EXCLUDED.acked_seq`, task, seq); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, "DELETE FROM outbox WHERE task_id = $1 AND seq <= $2", task, seq)
		return err
	})
}

func (s *Store) ForgetAck(ctx context.Context, task string) error {
	_, err := s.pool.Exec(ctx, "DELETE FROM outbox_ack WHERE task_id = $1", task)
	return err
}

func (s *Store) Snapshot(ctx context.Context, task string, start func(epoch, seq int64) error, send func(Change) error) error {
	options := pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
	return pgx.BeginTxFunc(ctx, s.pool, options, func(tx pgx.Tx) error {
		var epoch, seq int64
		err := tx.QueryRow(ctx, `
			SELECT coalesce(epoch, 0), last_seq FROM replicated_task LEFT JOIN task_owner USING (task_id)
			WHERE task_id = $1`, task).Scan(&epoch, &seq)
		if err != nil {
			return err
		}
		if err := start(epoch, seq); err != nil {
			return err
		}
		for _, t := range tables {
			rows, err := tx.Query(ctx, fmt.Sprintf("SELECT row_to_json(t)::text FROM %s t WHERE %s = $1", t.name, t.task), task)
			if err != nil {
				return err
			}
			var payload string
			if _, err := pgx.ForEachRow(rows, []any{&payload}, func() error {
				return send(Change{Kind: t.kind, Payload: payload})
			}); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) Applied(ctx context.Context, task string) (*int64, error) {
	return appliedSeq(ctx, s.pool, task)
}

func (s *Store) Apply(ctx context.Context, source, task string, epoch int64, changes []Change) (int64, error) {
	var applied int64
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := takeCopy(ctx, tx, source, task, epoch); err != nil {
			return err
		}
		found, err := appliedSeq(ctx, tx, task)
		if err != nil {
			return err
		}
		if found == nil {
			return &GapError{}
		}
		applied = *found
		for _, change := range changes {
			if change.Seq <= applied {
				continue
			}
			if change.Seq != applied+1 {
				return &GapError{Applied: found}
			}
			if err := write(ctx, tx, change); err != nil {
				return err
			}
			applied = change.Seq
		}
		_, err = tx.Exec(ctx, "UPDATE replica SET applied_seq = $2, updated_at = now() WHERE task_id = $1", task, applied)
		return err
	})
	return applied, err
}

func (s *Store) Replace(ctx context.Context, source, task string, epoch, seq int64, next func() (*Change, error)) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := takeCopy(ctx, tx, source, task, epoch); err != nil {
			return err
		}
		found, err := appliedSeq(ctx, tx, task)
		if err != nil {
			return err
		}
		if found != nil && *found > seq {
			return &GapError{Applied: found}
		}
		if err := stopSending(ctx, tx, task); err != nil {
			return err
		}
		for _, t := range tables {
			if _, err := tx.Exec(ctx, fmt.Sprintf("DELETE FROM %s WHERE %s = $1", t.name, t.task), task); err != nil {
				return err
			}
		}
		for {
			change, err := next()
			if err != nil {
				return err
			}
			if change == nil {
				break
			}
			if err := write(ctx, tx, *change); err != nil {
				return err
			}
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO replica (task_id, source, applied_seq) VALUES ($1, $2, $3)
			ON CONFLICT (task_id) DO UPDATE
				SET source = EXCLUDED.source, applied_seq = EXCLUDED.applied_seq, updated_at = now()`, task, source, seq)
		return err
	})
}

func (s *Store) Summary(ctx context.Context, task string) (*Summary, error) {
	summary := &Summary{Tables: map[string]Checksum{}}
	options := pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
	err := pgx.BeginTxFunc(ctx, s.pool, options, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `
			SELECT coalesce(
				(SELECT last_seq FROM replicated_task WHERE task_id = $1),
				(SELECT applied_seq FROM replica WHERE task_id = $1))`, task).Scan(&summary.Seq)
		if err != nil {
			return err
		}
		for _, t := range tables {
			var sum Checksum
			err := tx.QueryRow(ctx, fmt.Sprintf(`
				SELECT count(*), coalesce(md5(string_agg(hash, '' ORDER BY hash)), '')
				FROM (SELECT md5(t::text) AS hash FROM %s t WHERE %s = $1) hashes`, t.name, t.task), task).Scan(&sum.Rows, &sum.MD5)
			if err != nil {
				return err
			}
			summary.Tables[t.kind] = sum
		}
		return nil
	})
	return summary, err
}

type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func appliedSeq(ctx context.Context, db querier, task string) (*int64, error) {
	var applied int64
	err := db.QueryRow(ctx, "SELECT applied_seq FROM replica WHERE task_id = $1", task).Scan(&applied)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return &applied, err
}

func ownerEpoch(ctx context.Context, tx pgx.Tx, task string) (int64, error) {
	var epoch int64
	err := tx.QueryRow(ctx, "SELECT epoch FROM task_owner WHERE task_id = $1 FOR SHARE", task).Scan(&epoch)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	return epoch, err
}

func setEpoch(ctx context.Context, tx pgx.Tx, epoch int64) error {
	_, err := tx.Exec(ctx, "SELECT set_config('agentvisor.epoch', $1::text, true)", fmt.Sprint(epoch))
	return err
}

func takeCopy(ctx context.Context, tx pgx.Tx, source, task string, epoch int64) error {
	var current int64
	err := tx.QueryRow(ctx, `
		INSERT INTO task_owner AS old (task_id, epoch, owner_pod) VALUES ($1, $2, $3)
		ON CONFLICT (task_id) DO UPDATE SET epoch = EXCLUDED.epoch, owner_pod = EXCLUDED.owner_pod, claimed_at = now()
			WHERE old.epoch < EXCLUDED.epoch OR (old.epoch = EXCLUDED.epoch AND old.owner_pod = EXCLUDED.owner_pod)
		RETURNING epoch`, task, epoch, "cluster "+source).Scan(&current)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotSource
	}
	if err != nil {
		return err
	}
	return setEpoch(ctx, tx, epoch)
}

func stopSending(ctx context.Context, tx pgx.Tx, task string) error {
	for _, name := range []string{"replicated_task", "outbox", "outbox_ack"} {
		if _, err := tx.Exec(ctx, fmt.Sprintf("DELETE FROM %s WHERE task_id = $1", name), task); err != nil {
			return err
		}
	}
	return nil
}

func write(ctx context.Context, tx pgx.Tx, change Change) error {
	for _, t := range tables {
		if t.kind != change.Kind {
			continue
		}
		same := make([]string, len(t.key))
		for i, key := range t.key {
			same[i] = fmt.Sprintf("t.%s = new.%s", key, key)
		}
		record := fmt.Sprintf("json_populate_record(NULL::%s, $1::text::json) new", t.name)
		if _, err := tx.Exec(ctx, fmt.Sprintf("DELETE FROM %s t USING %s WHERE %s", t.name, record, strings.Join(same, " AND ")), change.Payload); err != nil {
			return err
		}
		if change.Deleted {
			return nil
		}
		_, err := tx.Exec(ctx, fmt.Sprintf("INSERT INTO %s SELECT * FROM %s", t.name, record), change.Payload)
		return err
	}
	return fmt.Errorf("unknown kind of change %q", change.Kind)
}
