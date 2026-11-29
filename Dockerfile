FROM apache/spark:3.5.3-python3
USER root
RUN pip install --no-cache-dir jupyterlab==4.2.5 pyspark==3.5.3 kafka-python==2.0.2 faker
ENV PYSPARK_PYTHON=python3 PYSPARK_DRIVER_PYTHON=python3
WORKDIR /home/work
