from airflow.models import DAG
from datetime import datetime, timedelta
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from transformers import pipeline
import json
from openai import OpenAI
import logging
import os

# Define a function to get a response from ChatGPT
def ask_question(context):
    try:
        logging.info(f"Generating tags for deal description: {context[:100]}...")  # Log first 100 chars
        
        client = OpenAI(
            # This is the default and can be omitted
            api_key=os.environ.get("OPENAI_API_KEY"),
        )

        response = client.responses.create(
            model="gpt-5-nano",
            instructions="You are a shopping assistant that helps categorize deals and products. Provide 3-5 relevant shopping tags in comma-separated format.",
            input=f"Generate shopping tags for this deal description: {context}",
        )

        return response.output_text
        
    except Exception as e:
        print(f"Failed to generate tags with ChatGPT: {str(e)}")
        return None

def attach_tags():
    try:
        # Try to read as JSON Lines format first
        json_data = []
        if os.path.exists("output.jsonl"):
            with open("output.jsonl", 'r') as json_file:
                for line_num, line in enumerate(json_file, 1):
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        item = json.loads(line)
                        json_data.append(item)
                    except json.JSONDecodeError as e:
                        logging.warning(f"Failed to parse line {line_num} in JSONL file: {e}. Skipping line.")
                        continue
        elif os.path.exists("output.json"):
            with open("output.json", 'r') as json_file:
                json_data = json.load(json_file)
        else:
            logging.error("No output file found (output.jsonl or output.json)")
            return
        
        for d in json_data:
            editors_note = d.get('description', "")
            print(d)
            if editors_note == "":
                continue
            answer = ask_question(editors_note)
            print(f"The LLM tags generated are: {answer}")
            break
    except json.JSONDecodeError as e:
        logging.error(f"Failed to parse JSON file: {e}")
        logging.error(f"Error at line {e.lineno}, column {e.colno}: {e.msg}")
        # Try to read the file as text to debug
        filename = "output.json" if os.path.exists("output.json") else "output.jsonl"
        with open(filename, 'r') as f:
            content = f.read()
            logging.error(f"First 500 chars of problematic line: {content[e.pos-250:e.pos+250] if e.pos < len(content) else 'EOF'}")
        raise
    except Exception as e:
        logging.error(f"Unexpected error in attach_tags: {e}")
        raise

args = {
    "owner": "Airflow",
    "start_date": datetime(2025, 8, 4),
    "depends_on_past": False,
    "retries": 1,
}

dag = DAG(
    dag_id="slickdeal_etl",
    schedule="*/180 * * * *",
    # schedule=None,
    default_args=args,
    catchup=False,
    tags=["slickdeal"],
)

slickdeal_task = BashOperator(
    task_id="crawl_slickdeal",
    bash_command="cd /opt/airflow/; rm output.json; scrapy crawl slickdeals -o output.json",
    dag=dag,
)

generate_tag_task = PythonOperator(
    task_id="generate_tag_task",
    python_callable=attach_tags,
    dag=dag,
)

slickdeal_task >> generate_tag_task
