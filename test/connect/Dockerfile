ARG KAFKA_IMAGE=apache/kafka:3.9.2@sha256:05b4616e0702ef2729327705d54ad6b50ea70b271c4b730fabd2320789fb7b02

FROM alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf AS fetcher

ARG COUCHBASE_CONNECT_VERSION=4.3.9
ARG COUCHBASE_CONNECT_SHA256=135673cf303b80244efe15d4536be4437674311dc3e094600e6d0d1b6a229dd9

RUN apk --no-cache add ca-certificates \
    && wget -qO /tmp/connector.zip \
      "https://packages.couchbase.com/clients/kafka/${COUCHBASE_CONNECT_VERSION}/couchbase-kafka-connect-couchbase-${COUCHBASE_CONNECT_VERSION}.zip" \
    && echo "${COUCHBASE_CONNECT_SHA256}  /tmp/connector.zip" | sha256sum -c - \
    && mkdir -p /plugins \
    && unzip -q /tmp/connector.zip -d /plugins \
    && rm -f /tmp/connector.zip

FROM ${KAFKA_IMAGE}

COPY --from=fetcher --chown=1000:1000 /plugins /opt/kafka/plugins
COPY --chown=1000:1000 --chmod=0444 connect-distributed.properties /opt/kafka/config/connect-distributed.properties

USER 1000:1000

EXPOSE 8083

CMD ["/opt/kafka/bin/connect-distributed.sh", "/opt/kafka/config/connect-distributed.properties"]
