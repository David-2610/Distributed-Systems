FROM scratch
ADD vendor/ubuntu-base-22.04.5-base-amd64.tar.gz /
ENV PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
COPY vendor/debs/ /tmp/lab-debs/
RUN DEBIAN_FRONTEND=noninteractive dpkg -i /tmp/lab-debs/libpython3.10-minimal_*.deb /tmp/lab-debs/libexpat1_*.deb /tmp/lab-debs/python3.10-minimal_*.deb \
 && DEBIAN_FRONTEND=noninteractive dpkg -i /tmp/lab-debs/python3-minimal_*.deb \
 && DEBIAN_FRONTEND=noninteractive dpkg -i --skip-same-version /tmp/lab-debs/*.deb \
 && rm -rf /tmp/lab-debs
ADD vendor/hadoop-3.3.6.tar.gz /opt/
ADD vendor/spark-3.5.7-bin-hadoop3.tgz /opt/
RUN ln -s /opt/hadoop-3.3.6 /opt/hadoop && ln -s /opt/spark-3.5.7-bin-hadoop3 /opt/spark
ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
ENV HADOOP_HOME=/opt/hadoop HADOOP_COMMON_HOME=/opt/hadoop HADOOP_HDFS_HOME=/opt/hadoop HADOOP_YARN_HOME=/opt/hadoop HADOOP_MAPRED_HOME=/opt/hadoop HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop SPARK_HOME=/opt/spark PYSPARK_PYTHON=python3
ENV PATH=/opt/hadoop/bin:/opt/spark/bin:${PATH}
RUN useradd -m lab && mkdir -p /data/name /data/blocks /opt/hadoop/logs && chown -R lab:lab /data /opt/hadoop/logs
COPY conf/ /opt/hadoop-3.3.6/etc/hadoop/
COPY start-node /usr/local/bin/start-node
USER lab
WORKDIR /home/lab
ENTRYPOINT ["/usr/local/bin/start-node"]
