FROM apache/spark:3.5.3

# The news job runs VADER on every worker.
USER root
RUN python3 -m pip install --no-cache-dir vaderSentiment==3.3.2 && mkdir -p /opt/spark/conf
COPY metrics.properties /opt/spark/conf/metrics.properties
USER spark
