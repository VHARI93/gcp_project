# Create docker file and image on Artifact registry and then deploy this app on Cloud Run.

from urllib import request
from vertexai.preview.generativemodels import GenerativeModel, Part
from flask import Flask, render_template
from google.cloud import storage

app = Flask(__name__)

BUCKET = 'bkt-gemini-sample'
client = storage.Client()

def upload_image_to_gcs(image_file):
    bucket = client.bucket(BUCKET)
    blob = bucket.blob(image_file.filename)
    blob.upload_from_string(image_file.read(),
                            content_type=image_file.content_type
                            )
    return f"gs://{BUCKET}/{image_file.filename}"

@app.route('/')
def index():
    return render_template('index.html')

@app.route('/generate', methods=['POST'])
def generate():
    question = request.form['question']
    uploaded_image = request.files['image']

    if not question:
        return 'Question is required'

    if not uploaded_image:
        return 'No image uploaded'

    image_uri = upload_image_to_gcs(uploaded_image)

    model = GenerativeModel('gemini-pro-1.5')
    img = Part.from_uri(image_uri, mime_type='image/jpeg')

    responses = model.generate_content(
        [question, img],
        generation_config={
            "max_output_tokens" : 2048,
            "temperature" : 0.5,
            "top_p" : 1,
            "top_k" : 32
        },
        stream=True
    )
    """Temperature controls how "surprising" the output is.
    Top_p controls the diversity of the output by adjusting the probability threshold.
    Top_k controls the diversity by limiting the number of tokens considered"""

    generated_responses = [response.candidates[0].content.parts[0].text for response in responses]
    responses_html = '<br>'.join(generated_responses)
    return responses_html

if __name__ == '__main__':
    app.run(debug=True)