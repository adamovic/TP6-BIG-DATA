FROM apache/spark:4.0.0-python3
USER root
RUN python3 -m pip install --no-cache-dir jupyterlab==4.4.6 ipykernel
ENV SPARK_HOME=/opt/spark
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip
RUN mkdir -p /home/jovyan/work
WORKDIR /home/jovyan
CMD ["jupyter", "lab", "--ip=0.0.0.0", "--port=8888", "--no-browser", "--allow-root", "--ServerApp.root_dir=/home/jovyan", "--IdentityProvider.token=bigdata"]

