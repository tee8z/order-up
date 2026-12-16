ARG VERIFIER_IMAGE
FROM ${VERIFIER_IMAGE} AS prepare
COPY prepare.sh /tmp/prepare.sh
RUN sh /tmp/prepare.sh

# Keep the original verifier entrypoint, runtime user and toolchain.
FROM ${VERIFIER_IMAGE}
COPY --from=prepare --chown=10001:10001 /tmp/generated /opt/fixture
COPY check.sh /opt/fixture/check.sh
ENV ORDER_UP_DATA_DIR=/opt/fixture/data GIT_CONFIG_GLOBAL=/opt/fixture/gitconfig
