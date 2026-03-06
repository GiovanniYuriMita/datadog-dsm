FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
WORKDIR /src

COPY ConsumerService.csproj ./
RUN dotnet restore ConsumerService.csproj

COPY . ./
RUN dotnet publish ConsumerService.csproj -c Release -o /app/publish /p:UseAppHost=false

FROM icr.io/ibm-messaging/mq:latest AS mqclient

FROM mcr.microsoft.com/dotnet/runtime:8.0 AS runtime
ARG DD_TRACE_VERSION=2.49.0
WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates \
    && curl -LO "https://github.com/DataDog/dd-trace-dotnet/releases/download/v${DD_TRACE_VERSION}/datadog-dotnet-apm_${DD_TRACE_VERSION}_amd64.deb" \
    && dpkg -i "datadog-dotnet-apm_${DD_TRACE_VERSION}_amd64.deb" \
    && rm "datadog-dotnet-apm_${DD_TRACE_VERSION}_amd64.deb" \
    && apt-get purge -y --auto-remove curl \
    && rm -rf /var/lib/apt/lists/*

ENV CORECLR_ENABLE_PROFILING=1
ENV CORECLR_PROFILER="{846F5F1C-F9AE-4B07-969E-05C26BC060D8}"
ENV CORECLR_PROFILER_PATH=/opt/datadog/Datadog.Trace.ClrProfiler.Native.so
ENV DD_DOTNET_TRACER_HOME=/opt/datadog
ENV DD_INTEGRATIONS=/opt/datadog/integrations.json
ENV DD_DATA_STREAMS_ENABLED=true
ENV MQ_INSTALLATION_PATH=/opt/mqm
ENV LD_LIBRARY_PATH=/opt/mqm/lib64:/opt/mqm/lib
ENV PATH=/opt/mqm/bin:${PATH}

COPY --from=mqclient /opt/mqm /opt/mqm
COPY --from=build /app/publish ./
ENTRYPOINT ["dotnet", "ConsumerService.dll"]
