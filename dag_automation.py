SELECT id, username, event, table_name, command, executed_at

FROM public.ddl_logs;


23 "ecp_user""ddl_command_end" "public.test_if" "ALTER TABLE" "2024-09-23 12:47:51.582797"

24 "ecp_user""sql_drop""public.test_if" "DROP TABLE" "2024-09-23 13:48:16.667628"

26 "ecp_user""ddl_command_end" "public.test_if" "CREATE TABLE" "2024-09-23 14:31:52.316783"



DECLARE

obj record;

BEGIN

FOR obj IN SELECT * FROM pg_event_trigger_ddl_commands() LOOP

IF (obj.object_type = 'table') THEN

INSERT INTO ddl_logs (username, event , command, table_name)

VALUES (session_user, TG_EVENT, TG_TAG, obj.object_identity );

END IF;

END LOOP;

END;





DECLARE

obj record;

BEGIN

FOR obj IN SELECT * FROM pg_event_trigger_dropped_objects() LOOP

IF (obj.object_type = 'table') THEN

INSERT INTO ddl_logs (username, event , command, table_name)

VALUES (session_user, TG_EVENT, TG_TAG, obj.object_identity );

END IF;

END LOOP;

END;



BEGIN

IF (TG_OP = 'INSERT') THEN

PERFORM pg_notify('trigger_notifications', 'Schema has changed.');

END IF;

RETURN NULL;

END;











import os

import json

from datetime import datetime

import requests

from googleapiclient import discovery

from oauth2client.client import GoogleCredentials

from kubernetes import client

import googleapiclient.discovery

from tempfile import NamedTemporaryFile

import kubernetes

import base64

import re

from ReduceReuseRecycle.gcp import load_log_config, get_company_name, get_numeric_project_id, get_project_id


logger = load_log_config()


def token(*scopes):

credentials = googleapiclient._auth.default_credentials()

scopes = [f'https://www.googleapis.com/auth/{s}' for s in scopes]

scoped = googleapiclient._auth.with_scopes(credentials, scopes)

googleapiclient._auth.refresh_credentials(scoped)

return scoped.token


def kubernetes_api(cluster):

kube_config = client.Configuration()

kube_config.host = f'https://{cluster["endpoint"]}'


kube_config.api_key_prefix['authorization'] = 'Bearer'

kube_config.api_key['authorization'] = token('cloud-platform')



with NamedTemporaryFile(delete=False) as cert:

cert.write(base64.decodebytes(cluster['masterAuth']['clusterCaCertificate'].encode()))

kube_config.ssl_ca_cert = cert.name


api_client = client.ApiClient(configuration=kube_config)

svc_api = client.AppsV1Api(api_client)


return api_client, svc_api


def list_deployments(api_instance, namespace):

# List Deployments

pods = api_instance.list_namespaced_pod(namespace)

for pod in pods.items:

print("Name: %s" % (pod.metadata.name))


def redeploy(api_instance, namespace, deployment_name):

# Patch the deployment to trigger a restart

body = {

"spec": {

"template": {

"metadata": {

"annotations": {

"kubectl.kubernetes.io/restartedAt": datetime.utcnow().isoformat()

}

}

}

}

}

deps = api_instance.patch_namespaced_deployment(name=deployment_name, namespace=namespace, body=body, pretty='true')


return deps




def read_pods(api_instance, namespace, pod_name):

pod = api_instance.read_namespaced_pod(pod_name, namespace, pretty='true')

print(pod)


def trigger_redeploydags_gcf(request):

try:

clstr_regex = "antm-gke"

project_id = get_numeric_project_id()

credentials = GoogleCredentials.get_application_default()

service = discovery.build('container', 'v1', credentials=credentials, cache_discovery=False)

request = service.projects().zones().clusters().list(projectId=project_id, zone='-')

conf_response = request.execute()

for clstr_nm in conf_response["clusters"]:

if re.match(clstr_regex, clstr_nm["name"]):

break

api_client, svc_api = kubernetes_api(clstr_nm)

namespace = "antm-gke-dig-slvr-dpdf-ecp-dev-ns"

deployment_name_one = "dag-executor"

deployment_name_two = "dag-executor-sync"

pod_name = ""


# read_pods(svc_api, namespace, pod_name)

# list_deployments(svc_api, namespace)

deps_one = redeploy(svc_api, namespace, deployment_name_one)

print(deps_one)

deps_two = redeploy(svc_api, namespace, deployment_name_two)

print(deps_two)


return json.dumps({"success": True}), 200, {'Content-Type': 'application/json'}



except Exception as error:

logger.error(f"Triggering payload cloud function failed")

logger.error(error)

return json.dumps(str(error)), 500, {'Content-Type': 'application/json'}