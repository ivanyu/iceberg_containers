FROM flink:1.20

EXPOSE 8081

COPY start-cluster.sh /opt/start-cluster.sh
RUN chmod +x /opt/start-cluster.sh

CMD ["/opt/start-cluster.sh"]
