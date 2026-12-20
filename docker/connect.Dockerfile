FROM alpine:3.20 AS connector-download
RUN apk add --no-cache curl unzip \
    && mkdir -p /tmp/kafka-connect-http \
    && curl -fsSL "https://github.com/castorm/kafka-connect-http/releases/download/v0.8.11/castorm-kafka-connect-http-0.8.11.zip" -o /tmp/kafka-connect-http.zip \
    && unzip -q /tmp/kafka-connect-http.zip -d /tmp/kafka-connect-http

FROM apache/kafka:3.8.0
USER root
RUN apk add --no-cache curl jq
COPY --from=connector-download /tmp/kafka-connect-http/ /opt/kafka/plugins/kafka-connect-http/
COPY connect/worker.properties /opt/kafka/config/connect-distributed.properties
ENV CONNECT_PLUGIN_PATH=/opt/kafka/plugins
USER appuser
CMD ["/opt/kafka/bin/connect-distributed.sh", "/opt/kafka/config/connect-distributed.properties"]
