FROM public.ecr.aws/lambda/python:3.12

COPY requirements.txt ${LAMBDA_TASK_ROOT}

RUN pip install -r requirements.txt

COPY handler.py fetcher.py s3writer.py ${LAMBDA_TASK_ROOT}

CMD ["handler.lambda_handler"]