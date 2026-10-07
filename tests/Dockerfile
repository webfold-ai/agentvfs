# The binary is built on the host because this workspace uses sibling path dependencies.
# Build on a compatible x86_64 glibc Linux host via tests/run.sh.
FROM gcr.io/distroless/cc-debian12:latest
COPY .integration-build/agentvfs /agentvfs
USER 65532:65532
EXPOSE 8770
ENTRYPOINT ["/agentvfs", "serve", "--port", "8770"]
