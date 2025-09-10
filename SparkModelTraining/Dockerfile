FROM bitnami/spark:latest

COPY . /app
COPY requirements.txt /app/
RUN cd /app && pip install -r requirements.txt

ENV SPARK_APPLICATION_PYTHON_LOCATION /app/app.py
ENV SPARK_MASTER_NAME spark
ENV SPARK_MASTER_PORT 7077


COPY submit.sh /
CMD ["/bin/bash", "/submit.sh"]