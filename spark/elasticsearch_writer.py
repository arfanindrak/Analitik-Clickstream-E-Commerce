import os
from elasticsearch import Elasticsearch, helpers

def get_es_client():
    # Detect if we are running inside Docker container or locally
    # If running inside docker, use internal service name: http://elasticsearch:9200
    # If running locally, use http://localhost:9200
    
    es_host = os.getenv("ELASTICSEARCH_INTERNAL_HOST", "elasticsearch:9200")
    # If we want a fallback or override:
    if os.getenv("RUNNING_LOCALLY") == "true":
        es_host = os.getenv("ELASTICSEARCH_HOST", "localhost:9200")
        
    url = f"http://{es_host}"
    return Elasticsearch(
        url,
        request_timeout=30,
        max_retries=10,
        retry_on_timeout=True
    )

def bulk_write_to_es(index_name_prefix, id_field=None):
    def _write(df, epoch_id):
        # We process dataframe using foreachPartition to run it in parallel across worker nodes
        def send_partition(partition):
            es = get_es_client()
            actions = []
            
            for row in partition:
                doc = row.asDict()
                
                # Format timestamps to ISO strings if they are datetime objects
                for key, val in doc.items():
                    if hasattr(val, 'isoformat'): # datetime object
                        doc[key] = val.isoformat()
                        
                # Handle window object from Spark group by
                # Spark window object is a Struct with start and end timestamps
                if 'window' in doc and doc['window'] is not None:
                    win = doc['window']
                    doc['window_start'] = win['start'].isoformat() if hasattr(win['start'], 'isoformat') else str(win['start'])
                    doc['window_end'] = win['end'].isoformat() if hasattr(win['end'], 'isoformat') else str(win['end'])
                    del doc['window'] # remove spark-internal window struct
                
                # Dynamic index name based on date (for rollover/management)
                # We can write to index_name_prefix (e.g. clickstream-tumbling)
                # and ES index template will handle the mapping
                action = {
                    "_index": index_name_prefix,
                    "_source": doc
                }
                
                # If there's a unique id field, use it to avoid duplicates
                if id_field and id_field in doc:
                    action["_id"] = str(doc[id_field])
                elif 'window_start' in doc and 'event_type' in doc:
                    # For aggregations, create a deterministic ID to make updates idempotent
                    # e.g., tumbling-2026-07-14T12:00:00-page_view
                    agg_type = doc.get('event_type', doc.get('product_category', 'all'))
                    action["_id"] = f"{doc['window_start']}-{agg_type}"
                elif 'window_start' in doc:
                    action["_id"] = f"{doc['window_start']}"
                    
                actions.append(action)
                
                # Bulk send in chunks of 500 documents
                if len(actions) >= 500:
                    helpers.bulk(es, actions)
                    actions = []
                    
            if actions:
                helpers.bulk(es, actions)
                
            es.close()
            
        df.rdd.foreachPartition(send_partition)
        
    return _write
