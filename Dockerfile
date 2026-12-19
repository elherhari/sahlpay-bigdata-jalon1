FROM apache/spark:3.5.3-python3
USER root

RUN python3 -m pip install --no-cache-dir --upgrade pip==25.0.1

RUN python3 -m pip install --no-cache-dir \
    jupyterlab==4.2.5 \
    pyspark==3.5.3 \
    kafka-python==2.0.2 \
    faker==35.2.2 \
    graphframes==0.6 \
    networkx==3.1 \
    matplotlib==3.7.5 \
    numpy==1.24.4

ENV PYSPARK_PYTHON=python3 PYSPARK_DRIVER_PYTHON=python3
WORKDIR /home/work
