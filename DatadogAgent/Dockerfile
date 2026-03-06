FROM icr.io/ibm-messaging/mq:latest AS mqclient

FROM gcr.io/datadoghq/agent:7.74.0-jmx

# IBM MQ client runtime libraries needed by the ibm_mq integration (pymqi).
COPY --from=mqclient /opt/mqm/lib64 /opt/mqm/lib64
COPY --from=mqclient /opt/mqm/lib /opt/mqm/lib

# Expose only MQ client libs to the dynamic linker and avoid overriding
# system OpenSSL libraries used by the Agent forwarder.
RUN cp -a /opt/mqm/lib64/libmq*.so* /usr/lib/x86_64-linux-gnu/ \
    && cp -a /opt/mqm/lib64/mqsimpleauth.so /usr/lib/x86_64-linux-gnu/ \
    && ldconfig
