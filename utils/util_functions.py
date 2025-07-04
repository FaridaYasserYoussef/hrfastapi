import fitz  # PyMuPDF
import tiktoken
# from dotenv import load_dotenv
from openai import OpenAI
from utils.util_classes import *
from utils.util_exceptions import *
import base64
import mimetypes
from pathlib import Path

def encode_image_to_data_url(image_path):
    mime_type, _ = mimetypes.guess_type(image_path)
    with open(image_path, "rb") as img_file:
        b64_encoded = base64.b64encode(img_file.read()).decode("utf-8")
    return f"data:{mime_type};base64,{b64_encoded}"
def extract_text_from_pdf(file_path):
    try:
        doc = fitz.open(file_path)
        text = ""
        for page in doc:
            text += page.get_text()
        return text.strip()
    except Exception as e:
        print(f"Error extracting text from PDF: {e}")
        return f"Error: Could not extract text from PDF. {e}"

def count_tokens(text):
    enc = tiktoken.get_encoding("o200k_base")
    return len(enc.encode(text))

def construct_llm_query(context, query):
    if isinstance(context, TextCntxt):
         
        content = [
        {
        "type": "input_text",
        "text": "you are the given pdf text let the user chat with you"
        },
         {
        "type": "input_text",
        "text": context.text
        }
        ]
    else:
        data_url = encode_image_to_data_url(context.image_path)
        content = [
        {
        "type": "input_text",
        "text": "you are the given image let the user chat with you"
        },
        {
        "type": "input_image",
        "image_url": data_url
       
        }
        ]
    text_query = {
            "type" : "input_text",
            "text": "answer this questions based on the above context " + query
        }
    content.append(text_query)
    return content


def send_llm_query(content):
    client = OpenAI()
    response  = client.responses.create(
        model= "gpt-4.1",
        input= [
            {
          "role": "user",
          "content": content
        }
        ]
    )
    print(response)
    return response.output[0].content[0].text

def get_upload_dir():
    # Get the project root directory (parent of utils)
    project_root = Path(__file__).parent.parent
    return project_root / "data" / "uploads"

def serialize_context(context_path, query):
    filename  = Path(context_path).name
    original_extension = filename.split(".")[1]
    if original_extension == "pdf":
        file_path = str(get_upload_dir()) + "/" + filename
        text = extract_text_from_pdf(file_path)
        full_context = "you are the given pdf text let the user chat with you" + "\n"+ text+ "\n" +   "answer this questions based on the above context " + query
        tokens = count_tokens(full_context)
        if tokens > 32768:
            raise InputTokenSurapassedError("Surpassed input token limit")
        
        context = TextCntxt("text", text)
    else:
        image_path =  str(get_upload_dir()) + "/" + filename
        image_endpoint = '/uploads/' + filename
        full_context ="you are the given image let the user chat with you" + "\n" +   "answer this questions based on the above context " + query
        tokens = count_tokens(full_context)
        if tokens > 32768:
            raise InputTokenSurapassedError("Surpassed input token limit")
        context = ImageCntxt("image", image_path, image_endpoint)
    return context


def main_chat_function(input_dict):
    try:
        uploaded_image_endpoint = ""
        query = input_dict["query"]
        context = serialize_context(input_dict["uploaded_file_path"], query)
        content = construct_llm_query(context, query)
        response = send_llm_query(content)
        if isinstance(context, ImageCntxt):
            uploaded_image_endpoint = context.image_endpoint
        return response, uploaded_image_endpoint
    except InputTokenSurapassedError:
        raise InputTokenSurapassedError("Surpassed input token limit")