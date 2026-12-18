# MinIO n'est plus distribué en image publique (Docker Hub et Quay l'ont retiré en 2025-2026).
# On compile donc le serveur et le client `mc` depuis leur code source officiel (GitHub), aux versions épinglées.
# Même version que celle du dossier technique : la console web (port 9001) est incluse dans cette version.
FROM golang:1.23-bookworm AS build
ENV CGO_ENABLED=0 GOTOOLCHAIN=auto
RUN go install -trimpath -ldflags "-s -w" github.com/minio/minio@RELEASE.2024-10-13T13-34-11Z \
 && go install -trimpath -ldflags "-s -w" github.com/minio/mc@RELEASE.2024-10-08T09-37-26Z

FROM alpine:3.20
RUN apk add --no-cache ca-certificates curl
COPY --from=build /go/bin/minio /usr/local/bin/minio
COPY --from=build /go/bin/mc /usr/local/bin/mc
EXPOSE 9000 9001
ENTRYPOINT ["minio"]
