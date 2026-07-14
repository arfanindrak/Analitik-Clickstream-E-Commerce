import os
import json
import urllib.request
import urllib.error
import time
from dotenv import load_dotenv

# Load env vars
load_dotenv()

ES_HOST = os.getenv("ELASTICSEARCH_HOST", "localhost:9200")
URL = f"http://{ES_HOST}"

def wait_for_elasticsearch(timeout=60):
    start = time.time()
    print(f"Waiting for Elasticsearch at {URL} to be ready...")
    while time.time() - start < timeout:
        try:
            with urllib.request.urlopen(URL) as response:
                if response.status == 200:
                    data = json.loads(response.read().decode('utf-8'))
                    print(f"Connected to Elasticsearch cluster: '{data.get('cluster_name')}' version: {data.get('version', {}).get('number')}")
                    return True
        except Exception:
            pass
        time.sleep(2)
    print("Timed out waiting for Elasticsearch.")
    return False

def setup_templates():
    template_file_path = os.path.join(os.path.dirname(__file__), 'index_templates.json')
    if not os.path.exists(template_file_path):
        print(f"Error: {template_file_path} not found.")
        return

    with open(template_file_path, 'r') as f:
        templates = json.load(f)

    for template_name, template_body in templates.items():
        template_url = f"{URL}/_index_template/{template_name}"
        req_data = json.dumps(template_body).encode('utf-8')
        
        req = urllib.request.Request(
            template_url,
            data=req_data,
            headers={'Content-Type': 'application/json'},
            method='PUT'
        )
        
        try:
            with urllib.request.urlopen(req) as response:
                if response.status == 200:
                    print(f"Successfully created index template: {template_name}")
                else:
                    print(f"Failed to create index template: {template_name}, status: {response.status}")
        except urllib.error.HTTPError as e:
            error_body = e.read().decode('utf-8')
            print(f"HTTP Error creating index template: {template_name}")
            print(f"Code: {e.code}, Reason: {e.reason}")
            print(f"Details: {error_body}")
        except Exception as e:
            print(f"Error creating index template: {template_name}: {e}")

if __name__ == "__main__":
    if wait_for_elasticsearch():
        setup_templates()
    else:
        print("Could not connect to Elasticsearch. Skipping template setup.")
        exit(1)
