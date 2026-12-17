FROM cassandra:4.1

# Show the metrics of the node to Prometheus, on port 7070.
ADD --chmod=644 https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/1.0.1/jmx_prometheus_javaagent-1.0.1.jar /opt/metrics-agent.jar
COPY metrics.yml /opt/metrics.yml
ENV JVM_EXTRA_OPTS="-javaagent:/opt/metrics-agent.jar=7070:/opt/metrics.yml"
