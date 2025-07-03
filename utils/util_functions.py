import fitz  # PyMuPDF
import tiktoken
from dotenv import load_dotenv
from openai import OpenAI
from utils.util_classes import *
import base64
import mimetypes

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
            "text": "answer this questions based on the above context in kuwaiti dialect: " + query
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

def serialize_context(context_path):
    pass

def main_chat_function(input_dict):
    query = input_dict["query"]
    context = serialize_context(input_dict["uploaded_file_path"])
    # check if context is image or pdf and serialize it
    # for pdf extract text
    # count token and compare to token limit if it surpasses it stop 
    # and return and error if not continue
    #  and for image just give it the
    # path and it will later be converted to a data url
    # call frst the construct llm qury functio then pass its output
    # to the  send_llm_query function whose output will be returned
    pass