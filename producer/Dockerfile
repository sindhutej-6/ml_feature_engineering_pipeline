FROM python:3.9-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install -i https://pypi.tuna.tsinghua.edu.cn/simple --no-cache-dir -r requirements.txt


COPY producer.py .

CMD ["python", "-u", "producer.py"]
