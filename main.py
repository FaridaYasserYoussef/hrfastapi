# main.py
from fastapi.responses import StreamingResponse
from fastapi import FastAPI, Request, File, UploadFile, Depends, HTTPException, Form
from fastapi.middleware.cors import CORSMiddleware
from pathlib import Path
import shutil
import uuid
from utils.util_functions_stream import *
from utils.util_functions import *
from utils.util_exceptions import *
from fastapi.staticfiles import StaticFiles
import os
from sqlalchemy.orm import Session
from typing import List
import models, schemas
from database import engine, get_db, SessionLocal
from sqlalchemy import text
from fastapi.responses import FileResponse
from fastapi import BackgroundTasks
import uuid
from pdfitdown.pdfconversion import Converter
from io import StringIO
import json
import asyncio
import time
import pandas as pd
models.Base.metadata.create_all(bind = engine)
app = FastAPI()
UPLOAD_DIR = Path(__file__).resolve().parents[0] / "data/uploads"
BATCH_DIR = Path(__file__).resolve().parents[0] / "data/batches"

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

@app.post("/upload_rubric_as_excel")
async def upload_rubric_as_excel(file: UploadFile = File(...), metadata: str = Form(None), db: Session = Depends(get_db)):
    try:
        meta = {}
        if metadata:
            meta = json.loads(metadata)
        # chat_id = meta.get("chatId")
        # edit_mode = meta.get("edit_mode")
        # db_chat = db.query(models.Chat).filter(models.Chat.id == chat_id).first()
        # if edit_mode == True:
        #         db_chat.resumes = []
        #         db.commit          
        original_extension = Path(file.filename).suffix.lower().lstrip(".")
        allowed_extensions = {"xlsx", "xls"}
        if original_extension not in allowed_extensions:
            return {"message": "error: file type is not allowed"}
        unique_filename = f"{uuid.uuid4()}.{original_extension}"
        save_path = str(UPLOAD_DIR) + "/" + unique_filename
        print(save_path)
        with open(save_path, "wb") as buffer:
            shutil.copyfileobj(file.file, buffer)
        # md_rubric = excel_to_md(unique_filename)
        # db_chat = db.query(models.Chat).filter(models.Chat.id == chat_id).first()
        # db_chat.rubric = md_rubric
        # db.commit()
        print(str(save_path))
        return {"detail": "success", "file_path": str(save_path)}
    except Exception as e:
        return {"detail": "fail", "message": str(e)}
    

@app.post("/cancel_excel_rubric_upload")
async def cancel_upload_rubric(request: Request):
    data = await request.json()
    file_path = data["file_path"]
    try:
        if os.path.exists(file_path):
            os.remove(file_path)

        return {"detail": "success"}
    except Exception as e:
        print("an error occured: " + str(e))
        return {"detail": "error"}

@app.post("/upload_resume_as_pdf")
async def upload_resume_as_pdf(file: UploadFile = File(...), metadata: str = Form(None), db: Session = Depends(get_db)):
    try:
        meta = {}
        if metadata:
            meta = json.loads(metadata)         
        original_extension = Path(file.filename).suffix.lower().lstrip(".")
        allowed_extensions = {"pdf"}
        if original_extension not in allowed_extensions:
            return {"message": "error: file type is not allowed"}
        unique_filename = f"{uuid.uuid4()}.{original_extension}"
        save_path = str(UPLOAD_DIR) + "/" + unique_filename
        print(save_path)
        with open(save_path, "wb") as buffer:
            shutil.copyfileobj(file.file, buffer)
        print(str(save_path))
        db_resume = None
        if meta["edit_mode"] == True:
            db_resume = db.query(models.Resume).filter(models.Resume.id == meta["db_id"]).first()
            db_resume.title = file.filename
            db_resume.file_path = unique_filename
        else:
            db_resume = models.Resume(
                    title=file.filename,
                    file_path=unique_filename,
                    chat_id=meta["chatId"]
            )
            next_id = db.execute(text("SELECT nextval('resumes_id_seq')")).scalar()
            db_resume.id = next_id
        # db.add(db_resume)
        # db.commit()
        # db.refresh(db_resume)
        return {"detail": "success", "resume":db_resume}
        # return {"detail": "success", "file_path": str(save_path)}
    except Exception as e:
        print(str(e))
        return {"detail": "fail", "message": str(e)}
    

@app.post("/batch_upload")
def batch_upload(files: list[UploadFile] =  File(...), metadata: str = Form(None), db: Session = Depends(get_db)):
    try:
        meta = {}
        if metadata:
            meta = json.loads(metadata)
        allowed_extensions = {"pdf"}
        file_names = []
        save_paths = []
        for file in files:
            original_extension = Path(file.filename).suffix.lower().lstrip(".")
            if original_extension not in allowed_extensions:
                return {"message": "error: file type is not allowed"}
            unique_filename = f"{uuid.uuid4()}.{original_extension}"
            file_names.append(unique_filename)
        
        if len(files) == len(file_names):
            db_batch = models.Batch(
                chat_id = meta["chat_id"],
                number_of_items = len(files)
                
            )
            tasks = []
            next_id = db.execute(text("SELECT nextval('batches_id_seq')")).scalar()
            db_batch.id = next_id
            db_chat = db.query(models.Chat).filter(models.Chat.id == meta["chat_id"]).first()
            # models.Chat.rubric
            scoring_rubric =  db_chat.rubric
            job_description = db_chat.job_description
            acceptance_threshold = db_chat.greater_than_accept
            borderline_threshold = db_chat.border_line
            rejection_threshold = db_chat.less_than_reject
            os.mkdir(BATCH_DIR+"/batch_"+str(db_batch.id))
            for i in range(len(files)):
                save_path = str(BATCH_DIR) + "/" + "batch_"+str(db_batch.id) + "/" + file_names[i]
                print(save_path)
                with open(save_path, "wb") as buffer:
                    shutil.copyfileobj(files[i].file, buffer)
                if os.path.exists(save_path):
                    save_paths.append(save_path)
                    resume_text = extract_text_from_pdf_stream("data/batches/"+ "batch_"+str(db_batch.id) + "/" + file_names[i])
                    task = {
                        "custom_id": f"task-{i}",
                        "method": "POST",
                        "url": "/v1/chat/completions",
                        "body": {
                            # This is what you would have in your Chat Completions API call
                            "model": "gpt-4.1-mini",
                            "temperature": 0.0,
                            "max_tokens":3500,
                            "response_format": { 
                                "type": "json_object"
                            },
                            "messages": [
                                {
                                    "role": "system",
                                    "content": construct_report_prompt(scoring_rubric, job_description, acceptance_threshold, borderline_threshold, rejection_threshold, resume_text)
                                },
                                {
                                    "role": "user",
                                    "content": text
                                }
                            ],
                        }
                    }
                    tasks.append(task)
            file_name=str(BATCH_DIR) + "/" + "batch_"+str(db_batch.id) + "/" + "batch_"+str(db_batch.id)+ ".jsonl"

            print("Batch input file : ",file_name)

            with open(file_name, 'w') as file:
                for obj in tasks:
                    file.write(json.dumps(obj) + '\n')
            client = OpenAI()
            batch_file = client.files.create(
                            file=open(file_name, "rb"),
                            purpose="batch"
                            )
            print("batch file:",batch_file)
            batch_job = client.batches.create(
                        input_file_id=batch_file.id,
                        endpoint="/v1/chat/completions",
                        completion_window="24h"
                        )
            return {"detail": "success", "batch_job_id": batch_job.id}

        else:
            raise Exception("missing files")

        

    except Exception as e:
        print(str(e))
        return {"detail": "fail", "message": str(e)}


@app.post("/get_jobs_status")
def get_jobs_status(payload: schemas.GetJobsStatusRequest, db: Session = Depends(get_db)):
    try:
        all_job_states = []
        # batch_db = db.query(models.Batch).filter(models.Batch.chat_id == payload.chat_id).first()
        for job_id in payload.job_ids:
            print(job_id)
            job_db = db.query(models.Jobs).filter(models.Jobs.id == job_id).first()
            all_job_states.append({"status": job_db.state_message, "percentage": job_db.percentage})
        return {"detail": "success", "job_states": all_job_states}
    except Exception as e:
        return {"detail": "fail", "message": str(e)}


@app.post("/cancel_pdf_resume_upload")
async def cancel_pdf_resume_upload(request: Request, db: Session = Depends(get_db)):
    data = await request.json()
    file_path = data["file_path"]
    # resume_id = data["resume_id"]
    try:
        if os.path.exists(file_path):
            os.remove(file_path)
        # db_resume = db.query(models.Resume).filter(models.Resume.id == resume_id).first()
        # db.delete(db_resume)
        return {"detail": "success"}
    except Exception as e:
        print("an error occured: " + str(e))
        return {"detail": "error"}
    

@app.post("/upload_file")
async def upload_files(file: UploadFile = File(...), metadata: str = Form(None), db: Session = Depends(get_db)):
    meta = {}
    if metadata:
        meta = json.loads(metadata)
    chat_id = meta.get("chatId")          
    file_name = meta.get("fileName")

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
        db_resume = models.Resume(
        title=file_name,
        file_path=save_path,
        chat_id=chat_id
        )
        db.add(db_resume)
        db.commit()
        db.refresh(db_resume)
        dict_to_return =  {
        "detail": "success",
        "message": "File uploaded successfully",
        "file_path": str(save_path),
        "resume_id": db_resume.id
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

@app.post("/cancel_resume_upload")
async def cancel_upload_image(request: Request, db: Session = Depends(get_db)):
    data = await request.json()
    file_path = data["file_path"]
    try:
        if os.path.exists(file_path):
            os.remove(file_path)
            db_resume = db.query(models.Resume).filter(models.Resume.id == data["resume_id"]).first()
            db.delete(db_resume)
            db.commit()
        return {"detail": "success"}
    except:
        return {"detail": "error"}


@app.post("/chat_stream")
async def chat_with_file_stream(request: Request):
    try:
        data = await request.json()
        print(data)
        def generate_response():
            stream = main_chat_function_stream(data)
            for chunk in stream:
                if chunk.choices and chunk.choices[0].delta and chunk.choices[0].delta.content:
                    yield f"data: {json.dumps({'content': chunk.choices[0].delta.content})}\n\n"
            # yield f"data: {json.dumps({'content': '[DONE]'})}\n\n"

        return StreamingResponse(
            generate_response(),
            media_type = "text/event-stream",
            headers = {
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "Access-Control-Allow-Origin": "*"
            }
        )
    except InputTokenSurapassedError:
        answer = {"detail": "fail", "message": "Surpassed input token limit"}
        return {"answer": answer}
    


@app.post("/chat_resume_stream")
async def chat_with_file_stream(request: Request, db: Session = Depends(get_db)):
    try:
        data = await request.json()
        print(data)
        db_resume = db.query(models.Resume).filter(models.Resume.chat_id == data["chat_id"]).first()
        resume_pdf_content = extract_text_from_pdf_stream("data/uploads/"+db_resume.file_path)
        def generate_response():
            stream = main_chat_function_resume_stream(data["query"], resume_pdf_content, db_resume.report_md)
            for chunk in stream:
                if chunk.choices and chunk.choices[0].delta and chunk.choices[0].delta.content:
                    yield f"data: {json.dumps({'content': chunk.choices[0].delta.content})}\n\n"
        return StreamingResponse(
            generate_response(),
            media_type = "text/event-stream",
            headers = {
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "Access-Control-Allow-Origin": "*"
            }
        )
    except InputTokenSurapassedError:
        answer = {"detail": "fail", "message": "Surpassed input token limit"}
        return {"answer": answer}
    
@app.post("/generate_job_description")
async def generate_job_description(payload: schemas.GenerateJobDescriptionRequest, db : Session = Depends(get_db)):
    print("The chat id called for generate_job_description is " + str(payload.chat_id))
    db_chat = db.query(models.Chat).filter(models.Chat.id == payload.chat_id).first()
    if payload.edit_mode == True:
            db_chat.rubric = None
            db.commit()
    if db_chat ==  None and payload.edit_mode == False:
        db_chat = models.Chat(id =  payload.chat_id )
        db.add(db_chat)
        db.commit()
        
    db_chat.jd_generation_prompt = payload.jd_generation_prompt
    db.commit()
    def generate_response():
        local_db = SessionLocal()
        try:
            db_chat_local = local_db.query(models.Chat).filter(models.Chat.id == payload.chat_id).first()
            stream = generate_jd_based_on_prompt(payload.jd_generation_prompt)
            generated_jd = ""
            for chunk in stream:
                if chunk.choices and chunk.choices[0].delta and chunk.choices[0].delta.content:
                    generated_jd += chunk.choices[0].delta.content
                    # db_chat_local.job_description = generated_jd
                    # print("saved so far is " + db_chat_local.job_description)  
                    # local_db.commit()
                    yield f"data: {json.dumps({'content': chunk.choices[0].delta.content})}\n\n"
            db_chat_local.job_description = generated_jd
            db_chat_local.rubric = None
            local_db.query(models.Resume).filter(models.Resume.chat_id == payload.chat_id).delete(synchronize_session=False)
            local_db.commit()
        finally:
            local_db.close()

    return StreamingResponse(
        generate_response(),
        media_type= "text/event-stream",
        headers= {
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "Access-Control-Allow-Origin": "*"
        }
    )

@app.post("/process_excel_rubric_to_md")
async def process_excel_rubric_to_md(payload: schemas.GenerateRubricFromExcelRequest, db : Session = Depends(get_db)):
    try:
        db_chat = db.query(models.Chat).filter(models.Chat.id == payload.chat_id).first()
        if payload.edit_mode == True:
                db_chat.resumes = []
                db.commit()
        print("received file path in process_excel_rubric_to_md",payload.file_path)
        md_rubric = excel_to_md(payload.file_path)
        print(md_rubric)
        db_chat = db.query(models.Chat).filter(models.Chat.id == payload.chat_id).first()
        db_chat.rubric = md_rubric
        db.commit()
        file_path = Path(payload.file_path)
        if file_path.exists():
            file_path.unlink()  # Deletes the file safely
        return {"detail": "success", "md_rubric": md_rubric}
    except Exception as e:
         return {"detail": "fail", "error": str(e)}
    
@app.post("/save_rubric")
async def save_rubric(payload : schemas.EditRubricRequest, db: Session = Depends(get_db)):
    try:
        db_chat = db.query(models.Chat).filter(models.Chat.id == payload.chat_id).first()
        db_chat.rubric = payload.rubric
        db_chat.resumes = []
        db.commit()
        return {"detail": "success"}
    except Exception as e:
        return {"detail": "fail", "message": str(e)}


@app.post("/get_batch_status")
async def get_batch_status(payload: schemas.GetBatchStatusRequest):
    return get_batch_status(payload.batch_job_id)

# @app.post("/save_rubric")
# async def save_rubric(payload : schemas.EditRubricRequest, db: Session = Depends(get_db)):
#     # try:
#         db_chat = db.query(models.Chat).filter(models.Chat.id == payload.chat_id).first()
#         df_received = pd.read_csv(StringIO(payload.rubric), sep="|", engine="python").dropna(axis=1, how="all")
#         df_received.columns = df_received.columns.str.strip()
#         print("columns", df_received.columns)
#         df_received = df_received[~df_received.apply(lambda row: row.astype(str).str.strip().str.fullmatch("-+")).all(axis=1)]
#         # total_points = db_chat.total_points_in_rubric
#         print("Weight %",list(df_received["Weight %"]))
#         # converted_weights_to_points = [(weight/100)*total_points for weight in list(df_received["Weight %"])]
#         # print("converted_weights_to_points",converted_weights_to_points)
#         rubric_before = db_chat.rubric
#         df_current = pd.read_csv(StringIO(rubric_before), sep="|", engine="python").dropna(axis=1, how="all")
#         df_current.columns = df_current.columns.str.strip()
#         df_current = df_current[~df_current.apply(lambda row: row.astype(str).str.strip().str.fullmatch("-+")).all(axis=1)]
#         df_current['Weight'] = converted_weights_to_points
#         md_rubric = df_current.to_markdown(index=False)
#         db_chat.rubric = md_rubric
#         db_chat.resumes = []
#         db.commit()
#         return {"detail": "success"}
#     # except Exception as e:
#     #     return {"detail": "fail", "message": str(e)}
    
@app.post("/add_rubric")
async def add_rubric(payload: schemas.GenerateRubricRequest, db : Session = Depends(get_db)):
    db_chat = db.query(models.Chat).filter(models.Chat.id == payload.chat_id).first()
    if payload.edit_mode == True:
            db_chat.resumes = []
            db.commit()
    try:
        job_description = db_chat.job_description
        generated_rubric = generate_rubric_based_on_jd_no_stream(job_description)
        # db_chat.rubric = generated_rubric
        data = json.loads(generated_rubric)
        print(data)
        # df = pd.read_csv(StringIO(generated_rubric), sep="|", engine="python").dropna(axis=1, how="all")
        df = pd.DataFrame(data)
        df.columns = df.columns.str.strip()
        # df.rename(columns={'Weight': "Weight %"}, inplace=True)
        df = df[~df.apply(lambda row: row.astype(str).str.strip().str.fullmatch("-+")).all(axis=1)]
        weights = [int(str(weight).strip()) for weight in df["Weight"].tolist()]
        weights_sum = sum(weights)
        # # db_chat.total_points_in_rubric = weights_sum
        # new_weights = [f"{(weight/weights_sum)*100:.2f}" for weight in weights]
        percentages = [(weight / weights_sum) * 100 for weight in weights]
        # Round to nearest integer
        rounded = [round(p) for p in percentages]

        # Fix rounding error
        diff = 100 - sum(rounded)
        if diff != 0:
            # Add the difference to the largest weight (or first if you prefer)
            max_idx = rounded.index(max(rounded))
            rounded[max_idx] += diff

        new_weights = [str(w) for w in rounded]
        df["Weight"] = new_weights
        md_rubric = df.to_markdown(index=False)
        print(md_rubric)
        db_chat.rubric = md_rubric
        print("md rubric is ", md_rubric)
        db.query(models.Resume).filter(models.Resume.chat_id == payload.chat_id).delete(synchronize_session=False)
        db.commit()
        return {"detail": "success", "rubric": md_rubric}
    except Exception as e:
        print(str(e))
        return {"detail": "fail", "message": str(e)}
    finally:
        db.close()
    

    

@app.post("/generate_rubric")
async def generate_rubric(payload: schemas.GenerateRubricRequest, db : Session = Depends(get_db)):
    db_chat = db.query(models.Chat).filter(models.Chat.id == payload.chat_id).first()
    if payload.edit_mode == True:
            db_chat.resumes = []
            db.commit()
    def generate_response():
        local_db = SessionLocal()
        try:
            db_chat_local = local_db.query(models.Chat).filter(models.Chat.id == payload.chat_id).first()
            job_description = db_chat_local.job_description
            stream = generate_rubric_based_on_jd(job_description)
            generated_rubric = ""
            for chunk in stream:
                if chunk.choices and chunk.choices[0].delta and chunk.choices[0].delta.content:
                    generated_rubric += chunk.choices[0].delta.content
                    # db_chat_local.rubric = generated_rubric  
                    # local_db.commit()
                    yield f"data: {json.dumps({'content': chunk.choices[0].delta.content})}\n\n"
            db_chat_local.rubric = generated_rubric
            local_db.query(models.Resume).filter(models.Resume.chat_id == payload.chat_id).delete(synchronize_session=False)
            local_db.commit()
        finally:
            local_db.close()

    return StreamingResponse(
        generate_response(),
        media_type= "text/event-stream",
        headers= {
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "Access-Control-Allow-Origin": "*"
        }
    )

@app.post("/get_resume_analysis_result")
async def get_resume_analysis_result(payload: schemas.GenerateResumeReportRequest, db: Session = Depends(get_db)):
    def generate_response():
        old_resume = None
        local_db = SessionLocal()
        old_resume_file_to_delete = None
        try:
            db_resume = None
            if payload.edit_mode == True:
                old_resume = local_db.query(models.Resume).filter(models.Resume.id == payload.resume_id).first()
                print("old resume file path",old_resume.file_path)
                old_resume_file_to_delete = os.path.join("data", "uploads", old_resume.file_path)
                db_resume = local_db.query(models.Resume).filter(models.Resume.id == payload.resume_id).first()
                db_resume.title  =  payload.title
                db_resume.file_path = payload.file_path
                print("new resume file path ", payload.file_path)
                db.commit()
            else:
                db_resume = models.Resume(
                    id = payload.resume_id,
                    title= payload.title,
                    file_path= payload.file_path,
                    chat_id= payload.chat_id
                )
                db.add(db_resume)
                db.commit()
            db_resume_local = local_db.query(models.Resume).filter(models.Resume.id == payload.resume_id).first()
            db_chat_local = local_db.query(models.Chat).filter(models.Chat.id == payload.chat_id).first()
            job_description = db_chat_local.job_description
            rubric = db_chat_local.rubric
            acceptance_threshold = db_chat_local.greater_than_accept
            rejection_threshold = db_chat_local.less_than_reject
            borderline_threshold = db_chat_local.border_line
            # borderline_end_threshold = db_chat_local.border_line_end
            extracted_resume_text =  extract_text_from_pdf_stream("data/uploads/"+payload.file_path)
            print(payload.file_path)
            print(extracted_resume_text)
            stream = generate_resume_report(job_description, extracted_resume_text, acceptance_threshold, rejection_threshold, borderline_threshold, rubric)
            generated_report = ""
            for chunk in stream:
                if chunk.choices and chunk.choices[0].delta and chunk.choices[0].delta.content:
                    generated_report += chunk.choices[0].delta.content
                    # db_chat_local.rubric = generated_rubric  
                    # local_db.commit()
                    yield f"data: {json.dumps({'content': chunk.choices[0].delta.content})}\n\n"
            db_resume_local.report_md = generated_report
            local_db.commit()
            if old_resume_file_to_delete and os.path.exists(old_resume_file_to_delete):
                    os.remove(old_resume_file_to_delete)
                    

        finally:
            local_db.close()

    return StreamingResponse(
        generate_response(),
        media_type= "text/event-stream",
        headers= {
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "Access-Control-Allow-Origin": "*"
        }
    )

@app.post("/get_all_chats", response_model= List[schemas.Chat])
async def get_all_chats(db : Session = Depends(get_db)):
    chats = db.query(models.Chat).all()
    if(len(chats) == 0):
        new_chat = models.Chat()
        db.add(new_chat)
        db.commit()
        db.refresh(new_chat)
        chats = db.query(models.Chat).all()
    return chats


@app.post("/edit_chat_title", response_model= schemas.Chat)
async def edit_chat_title(payload : schemas.EditChatTitleRequest, db : Session = Depends(get_db)):
        print("called edit title endpoint")
        db_chat = db.query(models.Chat).filter(models.Chat.id == payload.chat_id).first()
        if db_chat is None:
            raise HTTPException(status_code=404, detail="Chat not found")
        db_chat.title = payload.title
        db.commit()
        db.refresh(db_chat)
        return db_chat


@app.post("/edit_chat_greater_than_accept", response_model= schemas.Chat)
async def edit_chat_greater_than_accept(payload: schemas.EditChatGreaterThanAcceptRequest, db : Session = Depends(get_db)):
        db_chat = db.query(models.Chat).filter(models.Chat.id == payload.chat_id).first()
        if db_chat is None:
            raise HTTPException(status_code=404, detail="Chat not found")
        db_chat.greater_than_accept = payload.greater_than_accept
        db.query(models.Resume).filter(models.Resume.chat_id == payload.chat_id).delete(synchronize_session=False)
        db.commit()
        db.refresh(db_chat)
        return db_chat

@app.post("/edit_chat_less_than_reject", response_model= schemas.Chat)
async def edit_chat_less_than_reject(payload: schemas.EditChatLessThanRejectRequest, db : Session = Depends(get_db)):
        
        db_chat = db.query(models.Chat).filter(models.Chat.id == payload.chat_id).first()
        if db_chat is None:
            raise HTTPException(status_code=404, detail="Chat not found")
        db_chat.less_than_reject = payload.less_than_reject
        db.query(models.Resume).filter(models.Resume.chat_id == payload.chat_id).delete(synchronize_session=False)
        db.commit()
        db.refresh(db_chat)
        return db_chat

@app.post("/edit_chat_border_line_start", response_model= schemas.Chat)
async def edit_chat_border_line_start(payload: schemas.EditChatBorderLineStartRequest, db : Session = Depends(get_db)):
        db_chat = db.query(models.Chat).filter(models.Chat.id == payload.chat_id).first()
        if db_chat is None:
            raise HTTPException(status_code=404, detail="Chat not found")
        db_chat.border_line_start = payload.border_line_start
        db.query(models.Resume).filter(models.Resume.chat_id == payload.chat_id).delete(synchronize_session=False)
        db.commit()
        db.refresh(db_chat)
        return db_chat

@app.post("/edit_chat_border_line", response_model= schemas.Chat)
async def edit_chat_border_line(payload: schemas.EditChatBorderLineRequest, db : Session = Depends(get_db)):
        db_chat = db.query(models.Chat).filter(models.Chat.id == payload.chat_id).first()
        if db_chat is None:
            raise HTTPException(status_code=404, detail="Chat not found")
        db_chat.border_line = payload.border_line
        db.query(models.Resume).filter(models.Resume.chat_id == payload.chat_id).delete(synchronize_session=False)
        db.commit()
        db.refresh(db_chat)
        return db_chat

@app.post("/edit_chat_border_line_end", response_model= schemas.Chat)
async def edit_chat_border_line_end(payload: schemas.EditChatBorderLineEndRequest, db : Session = Depends(get_db)):
        
        db_chat = db.query(models.Chat).filter(models.Chat.id == payload.chat_id).first()
        if db_chat is None:
            raise HTTPException(status_code=404, detail="Chat not found")
        db_chat.border_line_end = payload.border_line_end
        db.query(models.Resume).filter(models.Resume.chat_id == payload.chat_id).delete(synchronize_session=False)
        db.commit()
        db.refresh(db_chat)
        return db_chat


@app.post("/delete_chat")
async def delete_chat( payload : schemas.DeleteChatRequest, db: Session = Depends(get_db)):
     try:
        #   data = await request.json()
          db_chat = db.query(models.Chat).filter(models.Chat.id == payload.chat_id).first()
          if db_chat is None:
            raise HTTPException(status_code=404, detail="Chat not found")
          db.query(models.Resume).filter(models.Resume.chat_id == payload.chat_id).delete(synchronize_session=False)
          db.delete(db_chat)
          db.commit()
          return {"detail": "success"}
     except Exception as e:
         return {"detail": "fail", "message": str(e)}
     
@app.post("/create_chat", response_model= schemas.Chat)
async def create_chat(chat: schemas.ChatCreate, db: Session = Depends(get_db)):
    db_chat = models.Chat(**chat.dict())
    db.add(db_chat)
    db.commit()
    db.refresh(db_chat)
    return db_chat


@app.post("/edit_chat_job_description", response_model= schemas.Chat)
async def edit_chat_job_description(payload: schemas.EditJobDescriptionRequest, db : Session = Depends(get_db)):
        db_chat = db.query(models.Chat).filter(models.Chat.id == payload.chat_id).first()
        
        if payload.edit_mode == True:
            db_chat.rubric = None
            db_chat.resumes = []
            db.commit()
        if db_chat ==  None and payload.edit_mode == False:
            db_chat = models.Chat(id =  payload.chat_id )
            db.add(db_chat)
            db.commit()
        if db_chat is None:
            raise HTTPException(status_code=404, detail="Chat not found")
        db_chat.job_description = payload.job_description
        db_chat.rubric = None
        db.query(models.Resume).filter(models.Resume.chat_id == payload.chat_id).delete(synchronize_session=False)
        db.commit()
        db.refresh(db_chat)
        return db_chat


@app.post("/convert_md_to_pdf")
async def convert_md_to_pdf(payload: schemas.ConvertMdToPdfRequest):
    try:
        pdf_filename = f"data/converted_files/{uuid.uuid4()}.pdf"
        md_filename = f"data/converted_files/{uuid.uuid4()}.md"
        with open(md_filename, "w") as f:
            f.write(payload.markdown)
        converter = Converter()
        converter.convert(file_path = md_filename, output_path = pdf_filename, title="test")
        os.unlink(md_filename)
        md_filename = None
        return FileResponse(pdf_filename, media_type="application/pdf", filename="converted.pdf")
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    

# @app.post("/set_rubric_to_null")
# async def set_rubric_to_null(payload: schemas.SetRubricToNullRequest, db: Session = Depends(get_db)):
#     try:
#         db_chat = db.query(models.Chat).filter(models.Chat.id == payload.chat_id).first()
#         db_chat.rubric = None
#         db.commit()
#     except:
#         pass



@app.post("/chat_resume_stream_v2")
async def chat_with_file_stream_v2(request: Request, db: Session = Depends(get_db)):
    try:
        data = await request.json()
        print(data)
        db_resume = db.query(models.Resume).filter(models.Resume.chat_id == data["chat_id"]).first()
        resume_pdf_content = extract_text_from_pdf_stream("code/data/uploads/"+db_resume.file_path)
        def generate_response():
            # stream = main_chat_function_resume_stream(data["query"], resume_pdf_content, db_resume.report_md)
            metadata = get_chat_with_resume_metadata(data["query"], resume_pdf_content, db_resume.report_md, data["history"], data["summary"])
            stream =  main_chat_function_resume_stream_v2(data["query"], resume_pdf_content, db_resume.report_md, data["history"], data["summary"], metadata["follow_up"], metadata["new_summary"])
            for chunk in stream:
                if chunk.choices and chunk.choices[0].delta and chunk.choices[0].delta.content:
                    yield f"event: message\ndata: {json.dumps({'content': chunk.choices[0].delta.content})}\n\n"
            meta = {"did_summarize": metadata["did_summarize"], "summary":  metadata["new_summary"]}
            yield f"event: metadata\ndata: {json.dumps(meta, ensure_ascii=False, separators=(',', ':'))}\n\n"
        return StreamingResponse(
            generate_response(),
            media_type = "text/event-stream",
            headers = {
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "Access-Control-Allow-Origin": "*"
            }
        )
    except InputTokenSurapassedError:
        answer = {"detail": "fail", "message": "Surpassed input token limit"}
        return {"answer": answer}
    


@app.post("/trigger_async_postprocessing")
async def trigger_async_postprocessing(payload: schemas.TriggerPostProcessingRequest, db: Session = Depends(get_db)):
    try:
        job_ids = []
        client = OpenAI()
        batch_job = client.batches.retrieve(payload.batch_job_id)
        result_file_id = batch_job.output_file_id
        result = client.files.content(result_file_id).content
        batch_db = db.query(models.Batch).filter(models.Batch.chat_id == payload.chat_id).first()
        result_file_name = BATCH_DIR + "/batch_" + str(batch_db.id) + "output_file"
        print(result_file_name)
        with open(result_file_name, 'wb') as file:
            file.write(result)
        results = []
        with open(result_file_name, 'r') as file:
            for line in file:
                json_object = json.loads(line.strip())
                results.append(json_object)

        for res in results:
            if "error" in res:
                continue
            content = result["response"]["body"]["choices"][0]["message"]["content"]
            db_batch_item = models.BatchItem(
                batch_id = batch_db.id,
                md_report = content
            )
            db_job = models.Job(
                batch_item_id = db_batch_item.id
            )
            asyncio.create_task(post_processing_async_process(db_job.id, db_batch_item.id))
            job_ids.append(db_job.id)
        return {"detail": "success", "job_ids_list": job_ids}
    except Exception as e:
        return {"detail": "fail", "message": str(e)}
    

async def post_processing_async_process(job_id, batch_item_id, db: Session = Depends(get_db)):
    db_job = db.query(models.Jobs).filter(models.Jobs.id == job_id).first()
    db_batch_item = db.query(models.BatchItem).filter(models.BatchItem.id == batch_item_id).first()
    try:
        db_job.state_message = "Started Parsing"
        db_job.percentage = 10
        parsed_dict = parse_resume_report(db_batch_item.md_report)
        db_job.state_message = "Done Parsing"
        db_job.percentage = 40
        time.sleep(5)
        db_job.state_message = "Saving"
        db_job.percentage = 50
        db_batch_item.candidate_name = parsed_dict["name"]
        db_batch_item.decision = parsed_dict["decision"]
        db_batch_item.score = parsed_dict["total_score"]
        db_batch_item.summary = parsed_dict["reasoning"]
        db_job.state_message = "Saved"
        db_job.percentage = 90
        time.sleep(5)
        db_job.state_message = "Complete"
        db_job.percentage = 100
        time.sleep(60)
        db.delete(db_job)
    except:
        db_job.state_message = "Failed"
        time.sleep(60)
        db.delete(db_job)
        db.delete(db_batch_item)

