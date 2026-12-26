FROM golang:1.27
RUN go install sigs.k8s.io/kubebuilder/v4@v4.16.0 \
 && go install sigs.k8s.io/controller-tools/cmd/controller-gen@v0.22.0 \
 && go install sigs.k8s.io/controller-runtime/tools/setup-envtest@release-0.25 \
 && mkdir -p /usr/local/kubebuilder \
 && ln -s "$(setup-envtest use 1.37.0 --bin-dir /opt/envtest -p path)" /usr/local/kubebuilder/bin
WORKDIR /src
