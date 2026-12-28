FROM eclipse-temurin:21-jre-alpine

WORKDIR /app

RUN apk add --no-cache curl \
    && addgroup -S -g 10001 taiyi \
    && adduser -S -D -H -u 10001 -G taiyi taiyi \
    && mkdir -p /app/ignite/work /app/logs \
    && chown -R taiyi:taiyi /app/ignite /app/logs

COPY --chown=taiyi:taiyi build/libs/taiyi-*-all.jar app.jar

# Config directory
COPY src/main/resources/config/ /app/config/

ENV IGNITE_WORK_DIR="/app/ignite/work"
ENV JAVA_OPTS="-Xms256m -Xmx256m -Djava.net.preferIPv4Stack=true"

USER taiyi:taiyi

EXPOSE 1883 8883 8080 9090 5701 47500 47100

HEALTHCHECK --interval=10s --timeout=5s --start-period=60s --retries=3 \
    CMD ["curl", "--fail", "--silent", "--show-error", "--connect-timeout", "1", "--max-time", "3", "http://127.0.0.1:8082/ready"]

# Required Ignite module access stays in the command when JAVA_OPTS is overridden.
ENTRYPOINT ["sh", "-c", "exec java --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.sql/java.sql=ALL-UNNAMED --add-opens=java.base/java.time=ALL-UNNAMED --add-opens=java.base/java.math=ALL-UNNAMED -Dconfig.dir=/app/config $JAVA_OPTS -jar app.jar"]
