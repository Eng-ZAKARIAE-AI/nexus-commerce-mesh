FROM busybox:1.37.0-uclibc AS probe
RUN mkdir -p /vol/tempo
FROM otel/opentelemetry-collector-contrib:0.140.0 AS collector
COPY --from=probe /bin/busybox /busybox
USER 65532:65532

FROM grafana/tempo:2.9.0 AS tempo
COPY --from=probe /bin/busybox /probe/busybox
COPY --from=probe --chown=10001:10001 /vol/ /var/
USER 10001:10001

FROM python:3.12.12-alpine AS bootstrap
RUN pip install --no-cache-dir kafka-python==2.2.15
COPY bootstrap.py /bootstrap.py
USER 65534:65534
ENTRYPOINT ["python", "-u", "/bootstrap.py"]
