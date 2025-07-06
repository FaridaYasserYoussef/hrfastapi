# main.py

from fastapi import FastAPI, Request, File, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from pathlib import Path
import shutil
import uuid
from utils.util_functions import *
from utils.util_exceptions import *
from fastapi.staticfiles import StaticFiles
import os
app = FastAPI()
UPLOAD_DIR = Path(__file__).resolve().parents[0] / "data/uploads"

app.mount("/uploads", StaticFiles(directory= "data/uploads"))

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"], 
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.get("/")
def read_root():
    return {"message": "Hello, FastAPI!"}


@app.post("/upload_file")
async def upload_files(file: UploadFile = File(...)):
    original_extension = Path(file.filename).suffix.lower().lstrip(".")
    allowed_extensions = {"jpg", "png", "jpeg", "pdf"}
    if original_extension not in allowed_extensions:
        return {"message": "error: file type is not allowed"}
    unique_filename = f"{uuid.uuid4()}.{original_extension}"
    save_path = str(UPLOAD_DIR) + "/" + unique_filename
    print(save_path)
    with open(save_path, "wb") as buffer:
        shutil.copyfileobj(file.file, buffer)
    
    dict_to_return  = {}
    if original_extension == "pdf":
        dict_to_return =  {
        "detail": "success",
        "message": "File uploaded successfully",
        "file_path": str(save_path)
        }
    else:
        dict_to_return =  {
            "detail": "success",
            "message": "File uploaded successfully",
            "file_path": str(save_path),
            "image_access_endpoint": "/uploads/"+unique_filename
        
        }
    return dict_to_return


@app.post("/chat")
async def chat_with_file(request: Request):
    try:
        data = await request.json()
        text, chat_name = main_chat_function(data)
        if chat_name == "":
            answer = {"detail": "success","text": text, "is_first": False}
        else:
            answer = {"detail": "success","text": text, "is_first": True, "chat_name": chat_name}
        return {"answer": answer}
    except InputTokenSurapassedError:
        answer = {"detail": "fail", "message": "Surpassed input token limit"}
        return {"answer": answer}
    except InvalidResponse:
        answer = {"detail": "fail", "message": "Invalid LLM response"}

    

@app.post("/cancel_file_upload")
async def cancel_upload_image(request: Request):
    data = await request.json()
    image_path = data["file_path"]
    try:
        if os.path.exists(image_path):
            os.remove(image_path)
            print("File deleted.")
        return {"detail": "success"}
    except:
        return {"detail": "error"}