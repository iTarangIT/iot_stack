FROM public.ecr.aws/docker/library/python:3.12.13-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY iot_archiver ./iot_archiver
COPY migrations ./migrations
RUN useradd --create-home --shell /usr/sbin/nologin app && mkdir /work && chown app /work
USER app
ENV WORK_DIR=/work PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "-m", "iot_archiver"]
CMD ["monthly"]
