FROM apache/spark:3.5.3-python3

USER root
RUN python3 -m pip install --no-cache-dir pymongo==4.10.1
# The base image gives the spark user no home folder, so spark-submit cannot cache downloaded connector JARs.
RUN mkdir -p /home/spark && chown spark:spark /home/spark

USER spark
