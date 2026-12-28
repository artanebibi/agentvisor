import csv
import statistics
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

RESULTS = Path(__file__).parent / "results"
LABELS = {
    "normal": "No disruption",
    "drain": "Drain",
    "scale_down": "Scale-down",
    "spot_120s": "Spot reclaim, 120 s",
    "spot_short": "Spot reclaim, too short",
    "pod_killed": "Pod force-deleted",
    "several_moves": "Three moves in one task",
    "node_stopped": "Node stopped",
    "split_brain": "Split brain",
}
MODES = {"baseline": ("Plain LangGraph", "#f47230"), "agentvisor": ("agentvisor", "#257de0")}
INK, MUTED, GRID = "#191919", "#666666", "#e7e7e7"


def load():
    runs = {}
    with (RESULTS / "e2e.csv").open(newline="") as file:
        for row in csv.DictReader(file):
            runs.setdefault((row["scenario"], row["mode"]), []).append(row)
    return runs


def values(runs, scenario, mode, column):
    return [float(row[column]) for row in runs.get((scenario, mode), [])]


def show(numbers, unit=""):
    if not numbers:
        return "-"
    text = f"{statistics.mean(numbers):.1f}".removesuffix(".0") + unit
    if min(numbers) != max(numbers):
        text += f" ({min(numbers):g} to {max(numbers):g})"
    return text


def write_table(runs, scenarios):
    columns = [("duplicate_writes", "Duplicate writes", ""), ("downtime_seconds", "Downtime", " s"), ("steps_rerun", "Steps run again", "")]
    names = [name for name, _ in MODES.values()]
    lines = [
        "# Results: agentvisor compared with plain LangGraph",
        "",
        "| Scenario | " + " | ".join(f"{title}: {name}" for _, title, _ in columns for name in names) + " | Finished | Runs |",
        "|---" * (len(columns) * 2 + 3) + "|",
    ]
    for scenario in scenarios:
        cells = [show(values(runs, scenario, mode, column), unit) for column, _, unit in columns for mode in MODES]
        rows = [row for mode in MODES for row in runs.get((scenario, mode), [])]
        finished = f"{sum(row['completed'] == 'True' for row in rows)} of {len(rows)}"
        count = " + ".join(str(len(runs.get((scenario, mode), []))) for mode in MODES)
        lines.append(f"| {LABELS[scenario]} | " + " | ".join(cells) + f" | {finished} | {count} |")

    lost = sum(sum(values(runs, scenario, mode, "steps_lost")) for scenario in scenarios for mode in MODES)
    rejected = sum(sum(values(runs, scenario, "agentvisor", "stale_writes_rejected")) for scenario in scenarios)
    lines += ["", f"Finished steps lost, both modes: {lost:g}. Database writes from an old agentvisor agent that were rejected: {rejected:g}."]
    plain, ours = (values(runs, "normal", mode, "seconds") for mode in MODES)
    if plain and ours:
        extra = statistics.mean(ours) - statistics.mean(plain)
        lines += ["", f"Without a disruption, agentvisor took {statistics.mean(ours):.1f} s and plain LangGraph {statistics.mean(plain):.1f} s "
                  f"for 1200 steps: {extra / 1200 * 1000:.1f} ms more per step. The mock LLM answers instantly in this scenario, so this is close to the worst case."]
    lines += [
        "",
        "![Duplicate writes](duplicate_writes.png)",
        "",
        "![Downtime](downtime.png)",
        "",
        "## How it was measured",
        "",
        "- Plain LangGraph is the same agent with LangGraph's own Postgres checkpoints, run as a Kubernetes Job with default settings. "
        "It stops when Kubernetes asks it to, and sends no idempotency key.",
        "- In every scenario with a disruption except the split brain, it comes during a write, which is the worst moment. At a random moment, duplicates would be rarer.",
        "- Downtime is the sum of all gaps longer than 1 second between new writes at the destination. "
        "The destination delays its reply to the interrupted write, by 3 seconds or by 20 in \"Spot reclaim, too short\". "
        "An agent that waits for that reply before it moves has the wait counted as downtime.",
        "- In the split brain the old agent keeps working, so there is no downtime. The damage shows up as duplicate writes instead.",
        "- The numbers come from one local kind cluster and mock services.",
        "",
    ]
    (RESULTS / "summary.md").write_text("\n".join(lines), encoding="utf-8", newline="\n")


def draw_panel(axis, runs, scenarios, column, unit):
    height = 0.34
    for offset, (mode, (name, color)) in zip((-0.19, 0.19), MODES.items()):
        for index, scenario in enumerate(scenarios):
            numbers = values(runs, scenario, mode, column)
            if not numbers:
                continue
            mean = statistics.mean(numbers)
            axis.barh(index + offset, mean, height, color=color, label=name if index == 0 else None, zorder=2)
            if min(numbers) != max(numbers):
                axis.plot([min(numbers), max(numbers)], [index + offset] * 2, color=INK, linewidth=1, zorder=3)
            text = f"{mean:.1f}".removesuffix(".0") + unit
            axis.annotate(text, (max(numbers), index + offset), xytext=(4, 0), textcoords="offset points", va="center", fontsize=9, color=INK)
    axis.set_yticks(range(len(scenarios)), [LABELS[scenario] for scenario in scenarios], fontsize=10, color=INK)
    axis.set_ylim(len(scenarios) - 0.5, -0.5)
    axis.margins(x=0.14)
    axis.set_xlim(left=0)
    axis.xaxis.set_major_locator(matplotlib.ticker.MaxNLocator(5, integer=True))
    axis.grid(axis="x", color=GRID, linewidth=0.8, zorder=0)
    axis.tick_params(length=0, labelcolor=MUTED, axis="x", labelsize=9)
    axis.tick_params(length=0, axis="y")
    for side in ("top", "right", "bottom"):
        axis.spines[side].set_visible(False)
    axis.spines["left"].set_color("#c2c2c2")


def draw(runs, scenarios, column, unit, large, title, axis_title):
    small = [scenario for scenario in scenarios if scenario != large]
    groups = [group for group in (small, [large] if large in scenarios else []) if group]
    figure, axes = plt.subplots(
        len(groups), 1, figsize=(9, 0.62 * len(scenarios) + 1.9), squeeze=False,
        height_ratios=[len(group) for group in groups], layout="constrained",
    )
    for axis, group in zip(axes[:, 0], groups):
        draw_panel(axis, runs, group, column, unit)
    axes[-1, 0].set_xlabel(axis_title + (". The two panels have different scales." if len(groups) > 1 else ""), fontsize=9, color=MUTED)
    handles, names = axes[0, 0].get_legend_handles_labels()
    figure.suptitle(title, x=0.01, ha="left", fontsize=13, fontweight="bold", color=INK)
    figure.legend(handles, names, loc="outside upper right", ncols=2, frameon=False, fontsize=10, labelcolor=INK)
    figure.savefig(RESULTS / f"{column.removesuffix('_seconds')}.png", dpi=150, facecolor="white")
    plt.close(figure)


def main():
    runs = load()
    scenarios = [scenario for scenario in LABELS if any((scenario, mode) in runs for mode in MODES)]
    write_table(runs, scenarios)
    draw(runs, scenarios, "duplicate_writes", "", "split_brain", "Duplicate writes", "Writes applied more than once")
    draw(runs, scenarios, "downtime_seconds", " s", "node_stopped", "Downtime", "Seconds without a new write")
    print("saved summary.md, duplicate_writes.png and downtime.png in test/e2e/results")


if __name__ == "__main__":
    main()
