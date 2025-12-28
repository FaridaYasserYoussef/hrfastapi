# main.py
from fastapi.responses import StreamingResponse
from fastapi import FastAPI, Request, File, UploadFile, Depends, HTTPException, Form, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pathlib import Path
import shutil
import uuid
import openai
from fastapi import BackgroundTasks
import tiktoken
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
import zipfile
from pprint import pprint
import traceback as tb
from typing import Set, Dict



models.Base.metadata.create_all(bind = engine)
app = FastAPI()
UPLOAD_DIR = Path(__file__).resolve().parents[0] / "data/uploads"
BATCH_DIR = Path(__file__).resolve().parents[0] / "data/batches"


# clients = set()
# client_info = {}
# clients_lock = asyncio.Lock()
clients: Set[WebSocket] = set()
client_info: Dict[WebSocket, 'ClientInfo'] = {}
clients_lock = asyncio.Lock()

# class ClientInfo:
#     def __init__(self):
#         self.snapshot_in_progress = True
#         self.queue = asyncio.Queue()
#         self.lock = asyncio.Lock()  # per-client lock



class ClientInfo:
    def __init__(self):
        self.snapshot_in_progress = True
        self.queue = asyncio.Queue()
        self.lock = asyncio.Lock()  # per-client lock
        self.last_ping = asyncio.get_event_loop().time()
        self.connection_active = True

# @app.websocket("/ws/updates")
# async def websocket_endpoint(ws: WebSocket):
#     await ws.accept()
#     client_info[ws] = ClientInfo()
#     async with clients_lock:
#         clients.add(ws)
#     asyncio.create_task(send_snapshot(ws))
#     try:
#         while True:
#             message = await ws.receive_text()
#             print("Received from client:", message)
#     except WebSocketDisconnect:
#         async with clients_lock:
#             clients.discard(ws)
#         client_info.pop(ws, None)


@app.websocket("/ws/updates")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    client_info[ws] = ClientInfo()
    async with clients_lock:
        clients.add(ws)
    # Start snapshot in background
    snapshot_task = asyncio.create_task(send_snapshot(ws))
    
    # Start heartbeat
    heartbeat_task = asyncio.create_task(heartbeat_monitor(ws))
    try:
        while True:
            try:
                # Set a timeout for receiving messages
                message = await asyncio.wait_for(ws.receive_text(), timeout=30.0)
                
                if message == "pong":
                    info = client_info.get(ws)
                    if info:
                        info.last_ping = asyncio.get_event_loop().time()
                    continue
                    
                print(f"Received from client: {message}")
                
            except asyncio.TimeoutError:
                # No message received in 30 seconds, but that's okay
                # Heartbeat will handle disconnection detection
                continue
                
    except WebSocketDisconnect:
        print("Client disconnected normally")
    except Exception as e:
        print(f"WebSocket error: {e}")
        tb.print_exc()
    finally:
        # Cleanup
        snapshot_task.cancel()
        heartbeat_task.cancel()
        
        async with clients_lock:
            clients.discard(ws)
        client_info.pop(ws, None)
        
        try:
            await ws.close()
        except:
            pass
        
        print("Client cleanup complete")

async def heartbeat_monitor(ws: WebSocket):
    """Send periodic pings and detect disconnection"""
    info = client_info.get(ws)
    if not info:
        return
        
    try:
        while True:
            await asyncio.sleep(15)  # Ping every 15 seconds
            
            # Check if last pong was too long ago
            time_since_pong = asyncio.get_event_loop().time() - info.last_ping
            if time_since_pong > 60:  # No pong in 60 seconds
                print(f"Client timeout - no pong in {time_since_pong}s")
                info.connection_active = False
                break
            
            try:
                await ws.send_json({"type": "ping"})
            except Exception as e:
                print(f"Heartbeat send failed: {e}")
                info.connection_active = False
                break
                
    except asyncio.CancelledError:
        pass





# async def send_snapshot(ws: WebSocket):
#     info: ClientInfo = client_info[ws]
#     with SessionLocal() as db:
#         db_active_batches = db.query(models.ActiveBatchStates).all()
#         list_of_states = []

#         for active_batch in db_active_batches:
#             batch_state = {
#                 "chat_id": active_batch.chat_id,
#                 "state_message": active_batch.state_message,
#             }

#             if active_batch.state_message == "post processing":
#                 db_jobs = (
#                     db.query(models.Jobs)
#                     .filter(models.Jobs.chat_id == active_batch.chat_id)
#                     .all()
#                 )
#                 job_response_list = [
#                     {
#                         "id": j.id,
#                         "batch_item_id": j.batch_item_id,
#                         "original_file_name": j.original_file_name,
#                         "state_message": j.state_message,
#                         "percentage": j.percentage,
#                         "failure_reason": j.failure_reason if j.state_message == "failed" else None
#                     }
#                     for j in db_jobs
#                 ]
#                 batch_state["jobs"] = job_response_list
#             elif active_batch.state_message == "validating":
#                 db_validate_jobs =  (
#                     db.query(models.ValidatingJobs)
#                     .filter(models.ValidatingJobs.chat_id == active_batch.chat_id)
#                     .all()
#                 )
#                 validate_job_response_list = [
#                     {
#                         "id": val_j.id,
#                         "original_file_name": val_j.original_file_name,
#                         "state_message": val_j.state_message,
#                         "failure_reason": val_j.failure_reason if val_j.state_message == "failed" else None

#                     }
#                     for val_j in db_validate_jobs
#                 ]
#                 batch_state["val_jobs"] = validate_job_response_list
#             elif active_batch.state_message == "generating":
#                 print("in generating in snapshot")
#                 db_generate_jobs =  (
#                     db.query(models.GeneratingJobs)
#                     .filter(models.GeneratingJobs.chat_id == active_batch.chat_id)
#                     .all()
#                 )
#                 generate_job_response_list = [
#                     {
#                     "id": gen_j.id,
#                     "original_file_name": gen_j.original_file_name,
#                     "state_message": gen_j.state_message,
#                     "failure_reason": gen_j.failure_reason if gen_j.state_message == "failed" else None
#                     }
#                     for gen_j in db_generate_jobs
#                 ]
#                 batch_state["gen_jobs"] = generate_job_response_list
#                 print(batch_state)
#             list_of_states.append(batch_state)

#     await ws.send_json({"type": "snapshot", "data": list_of_states})

#     # make snapshot completion + queue draining atomic
#     async with info.lock:
#         info.snapshot_in_progress = False
#         list_of_updates = []
#         while not info.queue.empty():
#             update = await info.queue.get()
#             list_of_updates.append(update)
#         if list_of_updates:
#             await ws.send_json({"type": "update", "data": list_of_updates})
#             print("Client caught up with all updates")


async def send_snapshot(ws: WebSocket):
    """Send initial snapshot with improved error handling"""
    info: ClientInfo = client_info.get(ws)
    if not info:
        return
        
    try:
        with SessionLocal() as db:
            db_active_batches = db.query(models.ActiveBatchStates).all()
            list_of_states = []

            for active_batch in db_active_batches:
                batch_state = {
                    "chat_id": active_batch.chat_id,
                    "state_message": active_batch.state_message,
                }

                if active_batch.state_message == "post processing":
                    db_jobs = (
                        db.query(models.Jobs)
                        .filter(models.Jobs.chat_id == active_batch.chat_id)
                        .all()
                    )
                    job_response_list = [
                        {
                            "id": j.id,
                            "batch_item_id": j.batch_item_id,
                            "original_file_name": j.original_file_name,
                            "state_message": j.state_message,
                            "percentage": j.percentage,
                            "failure_reason": j.failure_reason if j.state_message == "failed" else None
                        }
                        for j in db_jobs
                    ]
                    batch_state["jobs"] = job_response_list
                    
                elif active_batch.state_message == "validating":
                    db_validate_jobs = (
                        db.query(models.ValidatingJobs)
                        .filter(models.ValidatingJobs.chat_id == active_batch.chat_id)
                        .all()
                    )
                    validate_job_response_list = [
                        {
                            "id": val_j.id,
                            "original_file_name": val_j.original_file_name,
                            "state_message": val_j.state_message,
                            "failure_reason": val_j.failure_reason if val_j.state_message == "failed" else None
                        }
                        for val_j in db_validate_jobs
                    ]
                    batch_state["val_jobs"] = validate_job_response_list
                    
                elif active_batch.state_message == "generating":
                    db_generate_jobs = (
                        db.query(models.GeneratingJobs)
                        .filter(models.GeneratingJobs.chat_id == active_batch.chat_id)
                        .all()
                    )
                    generate_job_response_list = [
                        {
                            "id": gen_j.id,
                            "original_file_name": gen_j.original_file_name,
                            "state_message": gen_j.state_message,
                            "failure_reason": gen_j.failure_reason if gen_j.state_message == "failed" else None
                        }
                        for gen_j in db_generate_jobs
                    ]
                    batch_state["gen_jobs"] = generate_job_response_list
                    
                list_of_states.append(batch_state)

        # Send snapshot
        await ws.send_json({"type": "snapshot", "data": list_of_states})
        print("Snapshot sent successfully")

        # Atomically mark snapshot complete and drain queue
        async with info.lock:
            info.snapshot_in_progress = False
            
            # Drain queued updates
            queued_updates = []
            while not info.queue.empty():
                update = await info.queue.get()
                queued_updates.append(update)
            
            if queued_updates:
                await ws.send_json({"type": "update", "data": queued_updates})
                print(f"Sent {len(queued_updates)} queued updates")
                
    except Exception as e:
        print(f"Error sending snapshot: {e}")
        tb.print_exc()



# async def broadcast_update(update: dict):
#     chat_id = update.get("chat_id")
#     async with clients_lock:
#         current_clients = list(clients)

#     for ws in current_clients:
#         info = client_info.get(ws)
#         if not info:
#             continue

#         try:
#             async with info.lock:
#                 if info.snapshot_in_progress:
#                     new_queue = asyncio.Queue()
#                     while not info.queue.empty():
#                         queued_update = await info.queue.get()
#                         if queued_update.get("chat_id") != chat_id:
#                             await new_queue.put(queued_update)
#                     info.queue = new_queue
#                     await info.queue.put(update)
#                 else:
#                     await ws.send_json({"type": "update", "data": [update]})

#         except Exception:
#             async with clients_lock:
#                 clients.discard(ws)
#             client_info.pop(ws, None)


async def broadcast_update(update: dict):
    """Broadcast update with improved error handling and deduplication"""
    chat_id = update.get("chat_id")
    
    async with clients_lock:
        current_clients = list(clients)

    failed_clients = []
    
    for ws in current_clients:
        info = client_info.get(ws)
        if not info or not info.connection_active:
            failed_clients.append(ws)
            continue

        try:
            async with info.lock:
                if info.snapshot_in_progress:
                    # Deduplicate queued updates for same chat_id
                    new_queue = asyncio.Queue()
                    found_duplicate = False
                    
                    while not info.queue.empty():
                        queued_update = await info.queue.get()
                        
                        # Keep only latest update per chat_id + state_message combo
                        if (queued_update.get("chat_id") == chat_id and 
                            queued_update.get("state_message") == update.get("state_message")):
                            found_duplicate = True
                            continue
                            
                        await new_queue.put(queued_update)
                    
                    info.queue = new_queue
                    await info.queue.put(update)
                    
                    if not found_duplicate:
                        print(f"Queued update for chat {chat_id} (snapshot in progress)")
                else:
                    # Send immediately with timeout
                    await asyncio.wait_for(
                        ws.send_json({"type": "update", "data": [update]}),
                        timeout=5.0
                    )
                    
        except asyncio.TimeoutError:
            print(f"Timeout sending to client, marking for removal")
            failed_clients.append(ws)
            info.connection_active = False
            
        except Exception as e:
            print(f"Error broadcasting to client: {e}")
            failed_clients.append(ws)

    # Clean up failed clients
    if failed_clients:
        async with clients_lock:
            for ws in failed_clients:
                clients.discard(ws)
                client_info.pop(ws, None)
                try:
                    await ws.close()
                except:
                    pass            

# @app.websocket("/ws/updates")
# async def websocket_endpoint(ws: WebSocket):
#     await ws.accept()
#     client_info[ws] = ClientInfo()
#     async with clients_lock:
#         clients.add(ws)
    
#     # Send snapshot
#     asyncio.create_task(send_snapshot(ws))
    
#     # Add heartbeat task
#     async def heartbeat():
#         try:
#             while True:
#                 await asyncio.sleep(30)  # Send ping every 30 seconds
#                 if ws.client_state.value == 1:  # CONNECTED
#                     await ws.send_json({"type": "ping"})
#         except Exception as e:
#             print(f"Heartbeat error: {e}")
    
#     heartbeat_task = asyncio.create_task(heartbeat())
    
#     try:
#         while True:
#             message = await ws.receive_text()
#             print("Received from client:", message)
            
#             # Respond to pong
#             if message == "pong":
#                 continue
                
#     except WebSocketDisconnect:
#         print("Client disconnected")
#     except Exception as e:
#         print(f"WebSocket error: {e}")
#     finally:
#         heartbeat_task.cancel()
#         async with clients_lock:
#             clients.discard(ws)
#             client_info.pop(ws, None)
#         print("Cleaned up client")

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


# @app.post("/batch_upload")
# async def batch_upload(files: list[UploadFile] = File(...), metadata: str = Form(None), db: Session = Depends(get_db)):
#     failed_file_names = []
#     failure_reasons = []
#     print("\n" + "="*80)
#     print("🚀 BATCH_UPLOAD STARTED")
#     print("="*80)
#     meta = {}
#     if metadata:
#         meta = json.loads(metadata)
#     db_chat = db.query(models.Chat).filter(models.Chat.id == meta["chat_id"]).first()
#     if not db_chat:
#         print(f"❌ No chat found with ID: {meta['chat_id']}")
#         raise Exception(f"Chat not found: {meta['chat_id']}")
    
   

#     scoring_rubric = db_chat.rubric
#     job_description = db_chat.job_description
#     acceptance_threshold = db_chat.greater_than_accept
#     borderline_threshold = db_chat.border_line
#     rejection_threshold = db_chat.less_than_reject
#     try:
#         print("📝 Step 1: Parsing metadata")
        
#         print(f"✅ Metadata parsed: {meta}")
        
#         next_id = db.execute(text("SELECT nextval('batches_id_seq')")).scalar()
#         print(f"✅ Next batch ID: {next_id}")
        
#         db_batch = models.Batch(
#             chat_id=meta["chat_id"],
#             number_of_items=len(files)
#         )
#         db_batch.id = next_id
#         db.add(db_batch)
        
#         db.commit()
#         db.refresh(db_batch)

#         print("\n📝 Step 2: Creating ActiveBatchStates")
#         db_active_batch = models.ActiveBatchStates(
#             chat_id=meta["chat_id"],
#             state_message="uploaded"  # ⚠️ ADD THIS - it was missing!
#         )
#         db.add(db_active_batch)
#         db.commit()
#         db.refresh(db_active_batch)
#         print(f"✅ ActiveBatchStates created with ID: {db_active_batch.id if hasattr(db_active_batch, 'id') else 'NO ID'}")
#         broadcast_update({"state_message": "uploaded", "chat_id": meta["chat_id"]})
#         await asyncio.sleep(0.1)


#         db_active_batch.state_message = "triggering generation"
#         db.commit()
#         await broadcast_update({"state_message": "triggering validation", "chat_id": meta["chat_id"]})
#         await asyncio.sleep(0.1)

#         allowed_extensions = {"pdf"}
#         file_names = []
#         original_filenames = []
#         save_paths = []
#         file_names_for_validation = []
#         for file in files:
#             val_job = models.ValidatingJobs(
#                         chat_id=meta["chat_id"],
#                         original_file_name=file.filename
#                     )
#             db.add(val_job)
#             db.commit()
#             db.refresh(val_job)
#             parsed_val_job = {"original_file_name": file.filename, "state_message": "validating", "id": val_job.id}
#             file_names_for_validation.append(parsed_val_job)
        
#         # db_active_batch = db.query(models.ActiveBatchStates).filter(models.ActiveBatchStates.chat_id == meta["chat_id"]).first()
#         db_active_batch.state_message = "validating"
#         db.commit()
        
#         print(f"\n📝 Step 4: Validating {len(files)} files")
        

        
#         broadcast_update({"state_message": "validating", "chat_id": meta["chat_id"], "val_jobs": file_names_for_validation})
#         await asyncio.sleep(0.1)

#         passed_prompts = []
#         successful_files = []
#         for idx, file in enumerate(files):
#             print(f"  Checking file {idx + 1}: {file.filename}")
#             target_job = file_names_for_validation[idx]
#             original_extension = Path(file.filename).suffix.lower().lstrip(".")
#             if original_extension not in allowed_extensions:
                
#                 db_val_job = db.query(models.ValidatingJobs).filter(models.ValidatingJobs.id == target_job["id"]).first()
#                 db_val_job.state_message = "failed"
#                 db_val_job.failure_reason = "invalid file type"
#                 failed_file_names.append(file.filename)
#                 failure_reasons.append("invalid file type")
#                 db_batch.has_fails = True
#                 db.commit()
#                 target_job["state_message"] = "failed"
#                 target_job["failure_reason"] = "invalid file type"
#                 broadcast_update({"state_message": "validation-job-update", "chat_id": meta["chat_id"], "val_job": target_job})
#                 await asyncio.sleep(0.1)

#                 continue
#             unique_filename = f"{uuid.uuid4()}.{original_extension}"
            
#             temp_save_path = "data/batches/"  + unique_filename
#             try:
#                 with open(temp_save_path, "wb") as buffer:
#                     shutil.copyfileobj(file.file, buffer)
#                     print(f"    ✅ File saved")
#                 if os.path.exists(temp_save_path):
#                     resume_text = extract_text_from_pdf_stream("data/batches/" + unique_filename)
#                     whole_prompt = construct_report_prompt(scoring_rubric, job_description, acceptance_threshold, borderline_threshold, rejection_threshold, resume_text)
#                     enc = tiktoken.get_encoding("o200k_base")
#                     tokens_in_prompt = len(enc.encode(whole_prompt))
#                     if os.path.exists(temp_save_path):
#                         os.remove(temp_save_path)
#                         print("    🗑️ File deleted")
#                     if tokens_in_prompt > 32768:
#                         db_val_job = db.query(models.ValidatingJobs).filter(models.ValidatingJobs.id == target_job["id"]).first()
#                         db_val_job.state_message = "failed"
#                         db_val_job.failure_reason = "resume is too long"
#                         failed_file_names.append(file.filename)
#                         failure_reasons.append("resume is too long")
#                         db_batch.has_fails = True
#                         db.commit()
#                         target_job["state_message"] = "failed"
#                         target_job["failure_reason"] = "resume is too long"
#                         broadcast_update({"state_message": "validation-job-update", "chat_id": meta["chat_id"], "val_job": target_job})
#                         await asyncio.sleep(0.1)

#                         continue
#                     else:
#                         db_val_job = db.query(models.ValidatingJobs).filter(models.ValidatingJobs.id == target_job["id"]).first()
#                         db_val_job.state_message = "validated"
#                         db.commit()
#                         target_job["state_message"] = "validated"
#                         broadcast_update({"state_message": "validation-job-update", "chat_id": meta["chat_id"], "val_job": target_job})
#                         await asyncio.sleep(0.1)
#                         passed_prompts.append(whole_prompt)
#                         successful_files.append(file)
#                         file_names.append(unique_filename)

#             except Exception as e:
#                 db_val_job = db.query(models.ValidatingJobs).filter(models.ValidatingJobs.id == target_job["id"]).first()
#                 db_val_job.state_message = "failed"
#                 db_val_job.failure_reason = "failed to open"
#                 db_batch.has_fails = True
#                 db.commit()
#                 target_job["state_message"] = "failed"
#                 target_job["failure_reason"] = "failed to open"
#                 failed_file_names.append(file.filename)
#                 failure_reasons.append("failed to open")
#                 broadcast_update({"state_message": "validation-job-update", "chat_id": meta["chat_id"], "val_job": target_job})
#                 await asyncio.sleep(0.1)
#                 continue
#             db_active_batch.state_message = "triggering generation"
#             db.commit()
#             await broadcast_update({"state_message": "triggering generation", "chat_id": meta["chat_id"]})
#             await asyncio.sleep(0.1)
#             file_names_for_generation = []
#             for file in successful_files:
#                 gen_job = models.GeneratingJobs(
#                             chat_id=meta["chat_id"],
#                             original_file_name=file.filename
#                         )
#                 db.add(gen_job)
#                 db.commit()
#                 db.refresh(gen_job)
#                 parsed_gen_job = {"original_file_name": file.filename, "state_message": "generating", "id": gen_job.id}
#                 file_names_for_generation.append(parsed_gen_job)
#             db.query(models.ValidatingJobs).filter(models.ValidatingJobs.chat_id == meta["chat_id"]).delete(synchronize_session=False)
#             # db_active_batch = db.query(models.ActiveBatchStates).filter(models.ActiveBatchStates.chat_id == meta["chat_id"]).first()

#             db_active_batch.state_message = "generatng"
#             db.commit()
#             broadcast_update({"state_message": "generating", "chat_id": meta["chat_id"], "gen_jobs": file_names_for_generation})
#             await asyncio.sleep(0.1)




        
#         print("\n📝 Step 5: Getting next batch ID")
        
#         print(f"✅ Batch created with ID: {db_batch.id}")
        
        
#         print(f"✅ Chat config loaded for chat_id: {meta['chat_id']}")
        
#         print(f"\n📝 Step 8: Creating batch directory")
#         batch_dir = str(BATCH_DIR) + "/batch_" + str(db_batch.id)
#         print(f"  Directory: {batch_dir}")
#         try:
#             os.makedirs(batch_dir, exist_ok=True)
#             print(f"✅ Directory created")
#         except Exception as e:
#             print(f"❌ Failed to create directory: {e}")
#             raise

#         print(f"\n📝 Step 9: Processing {len(files)} files")
#         successfuly_generated_batch_items = []
#         successfuly_generated_filenames = []
#         for i in range(len(successful_files)):
#             print(f"\n  Processing file {i + 1}/{len(successful_files)}: {successful_files[i].filename}")
#             save_path = str(BATCH_DIR) + "/" + "batch_" + str(db_batch.id) + "/" + file_names[i]
#             print(f"    Save path: {save_path}")
            
#             try:
#                 with open(save_path, "wb") as buffer:
#                     shutil.copyfileobj(successful_files[i].file, buffer)
#                 print(f"    ✅ File saved")
#             except Exception as e:
#                 print(f"    ❌ Failed to save file: {e}")
#                 raise
            
#             if os.path.exists(save_path):
#                 save_paths.append(save_path)
#                 original_filenames.append(successful_files[i].filename)
                
#                 generated_report_stream = generate_resume_report_from_prompt(passed_prompts[i])
#                 generated_report = ""
#                 target_gen_job = file_names_for_generation[i]
#                 try:
#                     for chunk in generated_report_stream:
#                         if chunk.choices and chunk.choices[0].delta and chunk.choices[0].delta.content:
#                             generated_report += chunk.choices[0].delta.content
#                             # TODO: change in generation jobs that it has been generated
                            
#                             db_gen_job = db.query(models.GeneratingJobs).filter(models.GeneratingJobs.id == target_gen_job["id"]).first()
#                             db_gen_job.state_message = "generated"
#                             db.commit()
#                             target_gen_job["state_message"] = "generated"
#                             # TODO: broad cast the change
#                             broadcast_update({"state_message": "generation-job-update", "chat_id": meta["chat_id"], "gen_job": target_gen_job})
#                             await asyncio.sleep(0.1)
#                             # TODO: store the batch item to the database
#                             db_batch_item = models.BatchItem(
#                                 batch_id=db_batch.id,
#                                 md_report=generated_report
#                             )

#                             db.add(db_batch_item)
#                             db.flush()
#                             db.refresh(db_batch_item)
#                             successfuly_generated_batch_items.append(db_batch_item)
#                             successfuly_generated_filenames.append(successful_files[i].filename)

#                 except Exception as e:
#                     db_gen_job = db.query(models.GeneratingJobs).filter(models.GeneratingJobs.id == target_gen_job["id"]).first()
#                     db_gen_job.state_message = "failed"
#                     db_gen_job.failure_reason = str(e)
#                     failed_file_names.append(successful_files[i].filename)
#                     failure_reasons.append(str(e))
#                     db_batch.has_fails = True
#                     db.commit()
#                     target_gen_job["state_message"] = "failed"
#                     target_gen_job["failure_reason"] = str(e)
#                     broadcast_update({"state_message": "generation-job-update", "chat_id": meta["chat_id"], "gen_job": target_gen_job})
#                     await asyncio.sleep(0.1)

                


#         db.query(models.GeneratingJobs).filter(models.GeneratingJobs.chat_id == meta["chat_id"]).delete(synchronize_session=False)
#         db_active_batch.state_message = "triggering post processing"
#         db.commit()
#         await broadcast_update({"state_message": "triggering post processing", "chat_id": meta["chat_id"]})
#         await asyncio.sleep(0.1)
        
        
#         print("\n📝 Step 16: Starting post-processing")
#         try:
#             job_response_list = []
#             jobs = []
#             for i in range(len(successfuly_generated_batch_items)):
#                 db_job = db_job = models.Jobs(
#                     chat_id=meta["chat_id"],
#                     batch_item_id=successfuly_generated_batch_items[i].id,
#                     original_file_name=successfuly_generated_filenames[i]
#                 )
#                 db.add(db_job)
#                 db.commit()
#                 db.refresh(db_job)
#                 jobs.append(db_job)
#                 job_response_list.append({
#                     "id": db_job.id,
#                     "batch_item_id": successfuly_generated_batch_items[i].id,
#                     "original_file_name": db_job.original_file_name,
#                     "state_message": db_job.state_message,
#                     "percentage": db_job.percentage
#                 })
            

#             print(f"\n✅ Created {len(job_response_list)} jobs")

#             print("\n📝 Step 17: Broadcasting 'post processing' state")
#             db_active_batch.state_message = "post processing"
#             db.commit()
#             await broadcast_update({
#                 "state_message": "post processing", 
#                 "chat_id": meta["chat_id"], 
#                 "job_list": job_response_list
#             })
#             await asyncio.sleep(0.1)

#             for i in range(len(successfuly_generated_batch_items)):
#                 try:
#                     db_job = jobs[i]
#                     db_batch_item = successfuly_generated_batch_items[i]
#                     db_job.state_message = "Started Parsing"
#                     db_job.percentage = 10
#                     db.commit()

#                     job = {
#                         "id": db_job.id,
#                         "batch_item_id": db_batch_item.id,
#                         "original_file_name": db_job.original_file_name,
#                         "state_message": db_job.state_message,
#                         "percentage": db_job.percentage
#                     }

#                     broadcast_update({
#                         "chat_id": meta["chat_id"],
#                         "state_message": "post processing individual",
#                         "job": job
#                     })
#                     await asyncio.sleep(0.1)


#                     parsed_dict = parse_resume_report(db_batch_item.md_report)

#                     db_job.state_message = "Done Parsing"
#                     db_job.percentage = 40
#                     db.commit()

#                     job["state_message"] = db_job.state_message
#                     job["percentage"] = db_job.percentage

#                     broadcast_update({
#                         "chat_id":  meta["chat_id"],
#                         "state_message": "post processing individual",
#                         "job": job
#                     })
#                     await asyncio.sleep(0.1)

#                     db_job.state_message = "Saving"
#                     db_job.percentage = 50
#                     db.commit()

#                     job["state_message"] = db_job.state_message
#                     job["percentage"] = db_job.percentage

#                     broadcast_update({
#                         "chat_id": meta["chat_id"],
#                         "state_message": "post processing individual",
#                         "job": job
#                     })
#                     await asyncio.sleep(0.1)

#                     # Update BatchItem data
#                     db_batch_item.candidate_name = parsed_dict["name"]
#                     db_batch_item.decision = parsed_dict["decision"]
#                     db_batch_item.score = parsed_dict["total_score"]
#                     db_batch_item.summary = parsed_dict["reasoning"]
#                     db.commit()

#                     # --- Mark complete ---
#                     db_job.state_message = "Complete"
#                     db_job.percentage = 100
#                     db.commit()

#                     job["state_message"] = db_job.state_message
#                     job["percentage"] = db_job.percentage

#                     broadcast_update({
#                         "chat_id": meta["chat_id"],
#                         "state_message": "post processing individual",
#                         "job": job
#                     })
#                     await asyncio.sleep(0.1)

#                     # Delete job after completion
#                     job_id = db_job.id
#                     db.delete(db_job)
#                     db.commit()

#                     broadcast_update({
#                         "chat_id": meta["chat_id"],
#                         "state_message": "post processing individual complete",
#                         "job_id": job_id
#                     })
#                     await asyncio.sleep(0.1)

#                 except Exception as e:
#                     db_job.state_message = "failed"
#                     db_job.failure_reason = str(e)
#                     db.delete(db_batch_item)
#                     db_batch.has_fails = True
#                     db.commit()
#                     job["state_message"] = db_job.state_message
#                     job["failure_reson"] = str(e)
#                     failed_file_names.append(db_job.original_file_name)
#                     failure_reasons.append(str(e))
#                     broadcast_update({
#                         "chat_id": meta["chat_id"],
#                         "state_message": "post processing individual failed",
#                         "job": job
#                     })
#                     await asyncio.sleep(0.1)
#             from sqlalchemy.orm import joinedload
#             batch = db.query(models.Batch).options(joinedload(models.Batch.batch_items)).filter(models.Batch.chat_id == meta["chat_id"]).first()
#             batch_dict = {
#                 "id": batch.id,
#                 "chat_id": batch.chat_id,
#                 "number_of_items": batch.number_of_items,
#                 "batch_items": [
#                     {
#                         "id": item.id,
#                         "batch_id": item.batch_id,
#                         "candidate_name": item.candidate_name,
#                         "score": item.score,
#                         "decision": item.decision,
#                         "summary": item.summary
#                     }
#                     for item in batch.batch_items
#                 ] if batch.batch_items else [],
#             }

#             if not batch.batch_items:
#                 db_batch = db.query(models.Batch).filter(models.Batch.chat_id == meta["chat_id"]).first()
#                 db.delete(db_batch)
#                 db.commit()
#                 broadcast_update({
#                     "chat_id": meta["chat_id"], 
#                     "state_message": "batch fail", 
#                 })
#                 await asyncio.sleep(0.1)

#             else:
#                 broadcast_update({
#                     "chat_id": meta["chat_id"], 
#                     "state_message": "batch failed", 
#                     "batch": batch_dict
#                 })
#                 await asyncio.sleep(0.1)
#             db.delete(db_active_batch)
#             db.commit()
#             return {"detail": "success", "job_list": job_response_list}
            
#         except Exception as e:
#             print(f"\n❌ POST-PROCESSING EXCEPTION")
#             print(f"Type: {type(e).__name__}")
#             print(f"Message: {str(e)}")
#             tb.print_exc()
#             raise

#     except Exception as e:
#         print(f"\n" + "="*80)
#         print("❌ OUTER EXCEPTION CAUGHT")
#         print("="*80)
#         print(f"Type: {type(e).__name__}")
#         print(f"Message: {str(e)}")
#         tb.print_exc()
        
#         try:
#             if 'db_active_batch' in locals() and db_active_batch:
#                 print("Cleaning up ActiveBatchStates...")
#                 db.delete(db_active_batch)
#                 db.commit()
#                 print("✅ Cleanup successful")
#             meta = json.loads(metadata)
#             db_batch = db.query(models.Batch).filter(models.Batch.chat_id == meta["chat_id"]).first()
#             db.query(models.Jobs).filter(models.Jobs.chat_id == meta["chat_id"]).delete(synchronize_session=False)
#             db.query(models.BatchItem).filter(models.BatchItem.batch_id == db_batch.id).delete(synchronize_session=False)
#             db.delete(db_batch)
#             db.commit()
#             await broadcast_update({
#                     "state_message": "batch failed", 
#                     "chat_id": meta["chat_id"], 
#                 })

#         except Exception as cleanup_error:
#             print(f"❌ Cleanup error: {cleanup_error}")
        
        
#         print("="*80 + "\n")
#         return {"detail": "fail", "message": str(e)}
#     finally:
#         if failed_file_names and db_batch:
#             df = pd.DataFrame({
#             "file_name": failed_file_names,
#             "failure_reason": failure_reasons
#             })
#             save_path = str(BATCH_DIR) + "/" + "batch_" + str(db_batch.id) + "/"+"failed_report.xlsx"
#             df.to_excel(save_path, index=False)





@app.post("/batch_upload")
async def batch_upload(files: list[UploadFile] = File(...), metadata: str = Form(None), db: Session = Depends(get_db)):
    failed_file_names = []
    failure_reasons = []
    
    print("=== BATCH UPLOAD STARTED ===")
    
    meta = {}
    if metadata:
        meta = json.loads(metadata)
    
    chat_id = meta.get("chat_id")
    print(f"Processing batch upload for chat_id: {chat_id}")
    
    db_chat = db.query(models.Chat).filter(models.Chat.id == chat_id).first()
    if not db_chat:
        print(f"ERROR: Chat not found: {chat_id}")
        raise Exception(f"Chat not found: {chat_id}")
    
    scoring_rubric = db_chat.rubric
    job_description = db_chat.job_description
    acceptance_threshold = db_chat.greater_than_accept
    borderline_threshold = db_chat.border_line
    rejection_threshold = db_chat.less_than_reject
    
    try:
        # Create batch record
        db_batch = db.query(models.Batch).filter(models.Batch.chat_id == chat_id).first()
        if not db_batch:
            next_id = db.execute(text("SELECT nextval('batches_id_seq')")).scalar()
            print(f"Creating batch with ID: {next_id}, files count: {len(files)}")
            
            db_batch = models.Batch(
                chat_id=chat_id,
                number_of_items=len(files)
            )
            db_batch.id = next_id
            db.add(db_batch)
            db.commit()
            db.refresh(db_batch)

        # Create active batch state
        db_active_batch = models.ActiveBatchStates(
            chat_id=chat_id,
            state_message="uploaded"
        )
        db.add(db_active_batch)
        db.commit()
        db.refresh(db_active_batch)
        
        await broadcast_update({"state_message": "uploaded", "chat_id": chat_id})
        await asyncio.sleep(2)

        db_active_batch.state_message = "triggering validation"
        db.commit()
        await broadcast_update({"state_message": "triggering validation", "chat_id": chat_id})
        await asyncio.sleep(0.1)

        # Create validation jobs
        print(f"Creating validation jobs for {len(files)} files")
        allowed_extensions = {"pdf", "docx"}
        file_names = []
        original_filenames = []
        save_paths = []
        file_names_for_validation = []
        
        for file in files:
            val_job = models.ValidatingJobs(
                chat_id=chat_id,
                original_file_name=file.filename
            )
            db.add(val_job)
            db.commit()
            db.refresh(val_job)
            parsed_val_job = {
                "original_file_name": file.filename,
                "state_message": "validating",
                "id": val_job.id
            }
            file_names_for_validation.append(parsed_val_job)
        
        db_active_batch.state_message = "validating"
        db.commit()
        
        await broadcast_update({
            "state_message": "validating",
            "chat_id": chat_id,
            "val_jobs": file_names_for_validation
        })
        await asyncio.sleep(0.1)

        # Validate files
        print("Starting file validation")
        passed_prompts = []
        successful_files = []
        
        for idx, file in enumerate(files):
            target_job = file_names_for_validation[idx]
            original_extension = Path(file.filename).suffix.lower().lstrip(".")
            
            # Check file extension
            if original_extension not in allowed_extensions:
                print(f"WARNING: Invalid file type for {file.filename}: {original_extension}")
                db_val_job = db.query(models.ValidatingJobs).filter(
                    models.ValidatingJobs.id == target_job["id"]
                ).first()
                db_val_job.state_message = "failed"
                db_val_job.failure_reason = "invalid file type"
                failed_file_names.append(file.filename)
                failure_reasons.append("invalid file type")
                db_batch.has_fails = True
                db.commit()
                
                target_job["state_message"] = "failed"
                target_job["failure_reason"] = "invalid file type"
                await broadcast_update({
                    "state_message": "validation-job-update",
                    "chat_id": chat_id,
                    "val_job": target_job
                })
                await asyncio.sleep(0.1)
                continue
            
            unique_filename = f"{uuid.uuid4()}.{original_extension}"
            temp_save_path = "data/batches/" + unique_filename
            
            try:
                # Save temporary file
                with open(temp_save_path, "wb") as buffer:
                    shutil.copyfileobj(file.file, buffer)
                
                if os.path.exists(temp_save_path):
                    # Extract text and validate token count
                    if original_extension == "pdf":
                        resume_text = extract_text_from_pdf_stream("data/batches/" + unique_filename)
                    elif original_extension == "docx":
                        resume_text = extract_text_from_word("data/batches/" + unique_filename)
                    
                    whole_prompt = construct_report_prompt_short(scoring_rubric, job_description, acceptance_threshold, borderline_threshold, rejection_threshold, resume_text)
                    
                    enc = tiktoken.get_encoding("o200k_base")
                    tokens_in_prompt = len(enc.encode(whole_prompt))
                    
                    # Clean up temp file
                    if os.path.exists(temp_save_path):
                        os.remove(temp_save_path)
                    
                    # Check token limit
                    if tokens_in_prompt > 128000:
                        print(f"WARNING: Resume too long for {file.filename}: {tokens_in_prompt} tokens")
                        db_val_job = db.query(models.ValidatingJobs).filter(
                            models.ValidatingJobs.id == target_job["id"]
                        ).first()
                        db_val_job.state_message = "failed"
                        db_val_job.failure_reason = "resume is too long"
                        failed_file_names.append(file.filename)
                        failure_reasons.append("resume is too long")
                        db_batch.has_fails = True
                        db.commit()
                        
                        target_job["state_message"] = "failed"
                        target_job["failure_reason"] = "resume is too long"
                        await broadcast_update({
                            "state_message": "validation-job-update",
                            "chat_id": chat_id,
                            "val_job": target_job
                        })
                        await asyncio.sleep(0.1)
                        continue
                    else:
                        db_val_job = db.query(models.ValidatingJobs).filter(
                            models.ValidatingJobs.id == target_job["id"]
                        ).first()
                        db_val_job.state_message = "validated"
                        db.commit()
                        
                        target_job["state_message"] = "validated"
                        await broadcast_update({
                            "state_message": "validation-job-update",
                            "chat_id": chat_id,
                            "val_job": target_job
                        })
                        await asyncio.sleep(0.1)
                        
                        passed_prompts.append(whole_prompt)
                        successful_files.append(file)
                        file_names.append(unique_filename)

            except Exception as e:
                print(f"ERROR: Failed to validate {file.filename}: {str(e)}")
                db_val_job = db.query(models.ValidatingJobs).filter(
                    models.ValidatingJobs.id == target_job["id"]
                ).first()
                db_val_job.state_message = "failed"
                db_val_job.failure_reason = "failed to open"
                db_batch.has_fails = True
                db.commit()
                
                target_job["state_message"] = "failed"
                target_job["failure_reason"] = "failed to open"
                failed_file_names.append(file.filename)
                failure_reasons.append("failed to open")
                await broadcast_update({
                    "state_message": "validation-job-update",
                    "chat_id": chat_id,
                    "val_job": target_job
                })
                await asyncio.sleep(0.1)
                continue
        
        print(f"Validation complete: {len(successful_files)} passed, {len(failed_file_names)} failed")
        
        # Trigger generation
        db_active_batch.state_message = "triggering generation"
        db.commit()
        await broadcast_update({"state_message": "triggering generation", "chat_id": chat_id})
        await asyncio.sleep(0.1)
        
        # Create generation jobs
        file_names_for_generation = []
        for file in successful_files:
            gen_job = models.GeneratingJobs(
                chat_id=chat_id,
                original_file_name=file.filename
            )
            db.add(gen_job)
            db.commit()
            db.refresh(gen_job)
            parsed_gen_job = {
                "original_file_name": file.filename,
                "state_message": "generating",
                "id": gen_job.id
            }
            file_names_for_generation.append(parsed_gen_job)
        
        db.query(models.ValidatingJobs).filter(
            models.ValidatingJobs.chat_id == chat_id
        ).delete(synchronize_session=False)
        
        db_active_batch.state_message = "generating"
        db.commit()
        await broadcast_update({
            "state_message": "generating",
            "chat_id": chat_id,
            "gen_jobs": file_names_for_generation
        })
        await asyncio.sleep(0.1)

        # Create batch directory
        batch_dir = str(BATCH_DIR) + "/batch_" + str(db_batch.id)
        print(f"Creating batch directory: {batch_dir}")
        os.makedirs(batch_dir, exist_ok=True)

        # Process files and generate reports
        print(f"Starting report generation for {len(successful_files)} files")
        successfully_generated_batch_items = []
        successfully_generated_filenames = []
        
        for i in range(len(successful_files)):
            save_path = str(BATCH_DIR) + "/" + "batch_" + str(db_batch.id) + "/" + file_names[i]
            
            try:
                # Reset file pointer to beginning
                await successful_files[i].seek(0)  # ← Add this line!

                # Save file
                with open(save_path, "wb") as buffer:
                    shutil.copyfileobj(successful_files[i].file, buffer)
            except Exception as e:
                print(f"ERROR: Failed to save file {successful_files[i].filename}: {str(e)}")
                raise
            
            if os.path.exists(save_path):
                save_paths.append(save_path)
                original_filenames.append(successful_files[i].filename)
                
                # Generate report
                response_summary, total_tokens = generate_resume_report_from_prompt(passed_prompts[i])
                target_gen_job = file_names_for_generation[i]
                try:
                    
                    print(f"Report generated for {successful_files[i].filename}")
                    
                    # Update generation job
                    db_gen_job = db.query(models.GeneratingJobs).filter(
                        models.GeneratingJobs.id == target_gen_job["id"]
                    ).first()
                    db_gen_job.state_message = "generated"
                    db.commit()
                    
                    target_gen_job["state_message"] = "generated"
                    await broadcast_update({
                        "state_message": "generation-job-update",
                        "chat_id": chat_id,
                        "gen_job": target_gen_job
                    })
                    await asyncio.sleep(0.1)
                    
                    # Store batch item
                    db_batch_item = models.BatchItem(
                        batch_id=db_batch.id,
                        md_report_short=response_summary,
                        resume_file_path = save_path,
                        tokens = total_tokens
                    )
                    db.add(db_batch_item)
                    db.flush()
                    db.refresh(db_batch_item)
                    successfully_generated_batch_items.append(db_batch_item)
                    successfully_generated_filenames.append(successful_files[i].filename)

                except Exception as e:
                    print(f"ERROR: Failed to generate report for {successful_files[i].filename}: {str(e)}")
                    db_gen_job = db.query(models.GeneratingJobs).filter(
                        models.GeneratingJobs.id == target_gen_job["id"]
                    ).first()
                    db_gen_job.state_message = "failed"
                    db_gen_job.failure_reason = str(e)
                    failed_file_names.append(successful_files[i].filename)
                    failure_reasons.append(str(e))
                    db_batch.has_fails = True
                    db.commit()
                    
                    target_gen_job["state_message"] = "failed"
                    target_gen_job["failure_reason"] = str(e)
                    await broadcast_update({
                        "state_message": "generation-job-update",
                        "chat_id": chat_id,
                        "gen_job": target_gen_job
                    })
                    await asyncio.sleep(0.1)

        print(f"Generation complete: {len(successfully_generated_batch_items)} succeeded")

        db.query(models.GeneratingJobs).filter(
            models.GeneratingJobs.chat_id == chat_id
        ).delete(synchronize_session=False)
        
        db_active_batch.state_message = "triggering post processing"
        db.commit()
        await broadcast_update({"state_message": "triggering post processing", "chat_id": chat_id})
        await asyncio.sleep(0.1)
        
        # Post-processing
        print("Starting post-processing")
        try:
            job_response_list = []
            jobs = []
            
            for i in range(len(successfully_generated_batch_items)):
                db_job = models.Jobs(
                    chat_id=chat_id,
                    batch_item_id=successfully_generated_batch_items[i].id,
                    original_file_name=successfully_generated_filenames[i]
                )
                db.add(db_job)
                db.commit()
                db.refresh(db_job)
                jobs.append(db_job)
                job_response_list.append({
                    "id": db_job.id,
                    "batch_item_id": successfully_generated_batch_items[i].id,
                    "original_file_name": db_job.original_file_name,
                    "state_message": db_job.state_message,
                    "percentage": db_job.percentage
                })
            
            print(f"Created {len(job_response_list)} post-processing jobs")

            db_active_batch.state_message = "post processing"
            db.commit()
            await broadcast_update({
                "state_message": "post processing",
                "chat_id": chat_id,
                "job_list": job_response_list
            })
            await asyncio.sleep(0.1)

            # Process each job
            for i in range(len(successfully_generated_batch_items)):
                try:
                    db_job = jobs[i]
                    db_batch_item = successfully_generated_batch_items[i]
                    
                    # Parsing
                    db_job.state_message = "Started Parsing"
                    db_job.percentage = 10
                    db.commit()

                    job = {
                        "id": db_job.id,
                        "batch_item_id": db_batch_item.id,
                        "original_file_name": db_job.original_file_name,
                        "state_message": db_job.state_message,
                        "percentage": db_job.percentage
                    }

                    await broadcast_update({
                        "chat_id": chat_id,
                        "state_message": "post processing individual",
                        "job": job
                    })
                    await asyncio.sleep(0.1)

                    parsed_dict = parse_resume_report(db_batch_item.md_report_short)

                    db_job.state_message = "Done Parsing"
                    db_job.percentage = 40
                    db.commit()

                    job["state_message"] = db_job.state_message
                    job["percentage"] = db_job.percentage

                    await broadcast_update({
                        "chat_id": chat_id,
                        "state_message": "post processing individual",
                        "job": job
                    })
                    await asyncio.sleep(0.1)

                    # Saving
                    db_job.state_message = "Saving"
                    db_job.percentage = 50
                    db.commit()

                    job["state_message"] = db_job.state_message
                    job["percentage"] = db_job.percentage

                    await broadcast_update({
                        "chat_id": chat_id,
                        "state_message": "post processing individual",
                        "job": job
                    })
                    await asyncio.sleep(0.1)

                    # Update batch item
                    db_batch_item.candidate_name = parsed_dict["name"]
                    db_batch_item.decision = parsed_dict["decision"]
                    db_batch_item.score = parsed_dict["total_score"]
                    db_batch_item.summary = parsed_dict["reasoning"]
                    db.commit()

                    # Complete
                    db_job.state_message = "Complete"
                    db_job.percentage = 100
                    db.commit()

                    job["state_message"] = db_job.state_message
                    job["percentage"] = db_job.percentage

                    await broadcast_update({
                        "chat_id": chat_id,
                        "state_message": "post processing individual",
                        "job": job
                    })
                    await asyncio.sleep(0.1)

                    # Delete completed job
                    job_id = db_job.id
                    db.delete(db_job)
                    db.commit()

                    await broadcast_update({
                        "chat_id": chat_id,
                        "state_message": "post processing individual complete",
                        "job_id": job_id
                    })
                    await asyncio.sleep(0.1)

                except Exception as e:
                    print(f"ERROR: Post-processing failed for {db_job.original_file_name}: {str(e)}")
                    db_job.state_message = "failed"
                    db_job.failure_reason = str(e)
                    db.delete(db_batch_item)
                    db_batch.has_fails = True
                    db.commit()
                    
                    job["state_message"] = db_job.state_message
                    job["failure_reson"] = str(e)
                    failed_file_names.append(db_job.original_file_name)
                    failure_reasons.append(str(e))
                    
                    await broadcast_update({
                        "chat_id": chat_id,
                        "state_message": "post processing individual failed",
                        "job": job
                    })
                    await asyncio.sleep(0.1)
            
            print("Post-processing complete")
            
            # Final batch status
            from sqlalchemy.orm import joinedload
            batch = db.query(models.Batch).options(
                joinedload(models.Batch.batch_items)
            ).filter(models.Batch.chat_id == chat_id).first()
            
            batch_dict = {
                "id": batch.id,
                "chat_id": batch.chat_id,
                "number_of_items": batch.number_of_items,
                "batch_items": [
                    {
                        "id": item.id,
                        "batch_id": item.batch_id,
                        "candidate_name": item.candidate_name,
                        "score": item.score,
                        "tokens": item.tokens,
                        "resume_file_path": item.resume_file_path,
                        "decision": item.decision,
                        "summary": item.summary,
                        "md_report": item.md_report
                    }
                    for item in batch.batch_items
                ] if batch.batch_items else [],
            }

            if not batch.batch_items:
                print("WARNING: No batch items created, deleting batch")
                db_batch = db.query(models.Batch).filter(models.Batch.chat_id == chat_id).first()
                db.delete(db_batch)
                db.commit()
                await broadcast_update({
                    "chat_id": chat_id,
                    "state_message": "batch fail",
                })
                await asyncio.sleep(0.1)
            else:
                await broadcast_update({
                    "chat_id": chat_id,
                    "state_message": "batch fetch",
                    "batch": batch_dict
                })
                await asyncio.sleep(0.1)
            
            db.delete(db_active_batch)
            db.commit()
            
            print(f"=== BATCH UPLOAD COMPLETED: {len(job_response_list)} jobs processed ===")
            return {"detail": "success", "job_list": job_response_list}
            
        except Exception as e:
            print(f"ERROR: Post-processing exception: {type(e).__name__} - {str(e)}")
            tb.print_exc()
            raise

    except Exception as e:
        print(f"ERROR: Batch upload failed: {type(e).__name__} - {str(e)}")
        tb.print_exc()
        
        try:
            # Cleanup
            if 'db_active_batch' in locals() and db_active_batch:
                print("Cleaning up active batch state")
                db.delete(db_active_batch)
                db.commit()
            
            meta = json.loads(metadata)
            db_batch = db.query(models.Batch).filter(models.Batch.chat_id == meta["chat_id"]).first()
            db.query(models.Jobs).filter(models.Jobs.chat_id == meta["chat_id"]).delete(synchronize_session=False)
            db.query(models.BatchItem).filter(models.BatchItem.batch_id == db_batch.id).delete(synchronize_session=False)
            db.delete(db_batch)
            db.commit()
            
            await broadcast_update({
                "state_message": "batch failed",
                "chat_id": meta["chat_id"],
            })

        except Exception as cleanup_error:
            print(f"ERROR: Cleanup error: {str(cleanup_error)}")
        
        return {"detail": "fail", "message": str(e)}
    
    finally:
        # Save failure report if any failures occurred
        if failed_file_names and db_batch:
            print(f"Saving failure report: {len(failed_file_names)} failures")
            df = pd.DataFrame({
                "file_name": failed_file_names,
                "failure_reason": failure_reasons
            })
            save_path = str(BATCH_DIR) + "/" + "batch_" + str(db_batch.id) + "/" + "failed_report.xlsx"
            df.to_excel(save_path, index=False)


@app.get("/batches/{batch_id}/failed-report")
def download_failed_report(batch_id: int):
    file_path = (
        BATCH_DIR
        / f"batch_{batch_id}"
        / "failed_report.xlsx"
    )

    if not file_path.exists():
        raise HTTPException(
            status_code=404,
            detail="Failed report not found for this batch"
        )

    return FileResponse(
        path=file_path,
        filename="failed_report.xlsx",
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    )
        
#
# @app.post("/get_jobs_status")
# def get_jobs_status(payload: schemas.GetJobsStatusRequest, db: Session = Depends(get_db)):
#     try:
#         all_job_states = []
#         # batch_db = db.query(models.Batch).filter(models.Batch.chat_id == payload.chat_id).first()
#         for job_id in payload.job_ids:
#             print(job_id)
#             job_db = db.query(models.Jobs).filter(models.Jobs.id == job_id).first()
#             all_job_states.append(job_db)
#         print("all jobs state is", all_job_states)
#         return {"detail": "success", "job_states": all_job_states}
#     except Exception as e:
#         return {"detail": "fail", "message": str(e)}



@app.post("/get_jobs_status")
def get_jobs_status(payload: schemas.GetJobsStatusRequest, db: Session = Depends(get_db)):
    try:
        print(f"=== GET_JOBS_STATUS called with job_ids: {payload.job_dicts} ===")
        all_job_states = []
        
        for job_dict in payload.job_dicts:
            print(f"Querying job_id: {job_dict["id"]}")
            job_db = db.query(models.Jobs).filter(models.Jobs.id == job_dict["id"]).first()
            
            if job_db:
                job_state = {
                    "id": job_db.id,
                    "batch_item_id": job_db.batch_item_id,
                    "original_file_name": job_db.original_file_name,
                    "state_message": job_db.state_message,
                    "percentage": job_db.percentage
                }
                all_job_states.append(job_state)
                print(f"Found job {job_dict["id"]}: {job_state}")
            else:
                # Job not found - it may have been deleted (completed)
                print(f"Job {job_dict["id"]} not found in database (may be completed)")
                all_job_states.append({
                    "id": job_dict["id"],
                    "state_message": "Completed",
                    "percentage": 100,
                    "original_file_name": job_dict.get("original_file_name"),
                    "deleted": True
                })
        
        print(f"Returning {len(all_job_states)} job states")
        return {"detail": "success", "job_states": all_job_states}
        
    except Exception as e:
        print(f"ERROR in get_jobs_status: {str(e)}")
        tb.print_exc()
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
            batch_id = local_db.query(models.Batch).filter(models.Batch.chat_id == payload.chat_id).first().id if local_db.query(models.Batch).filter(models.Batch.chat_id == payload.chat_id).first() else None
            if batch_id:
                # delete batch from db
                local_db.query(models.BatchItem).filter(models.BatchItem.batch_id == batch_id).delete(synchronize_session=False)

                local_db.query(models.Batch).filter(models.Batch.id == batch_id).delete(synchronize_session=False)
                # delete batch items that are related to the batch
                # delete the folders
                folder_path = str(BATCH_DIR) + "/batch_" + str(batch_id)
                if os.path.exists(folder_path):
                    shutil.rmtree(folder_path)
                    print("Folder deleted")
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
        batch_id = db.query(models.Batch).filter(models.Batch.chat_id == payload.chat_id).first().id if db.query(models.Batch).filter(models.Batch.chat_id == payload.chat_id).first() else None
        if batch_id:
            db.query(models.BatchItem).filter(models.BatchItem.batch_id == batch_id).delete(synchronize_session=False)
            # delete batch from db
            db.query(models.Batch).filter(models.Batch.id == batch_id).delete(synchronize_session=False)
            # delete batch items that are related to the batch
            # delete the folders
            folder_path = str(BATCH_DIR) + "/batch_" + str(batch_id)
            if os.path.exists(folder_path):
                shutil.rmtree(folder_path)
                print("Folder deleted")
        db.commit()
        return {"detail": "success"}
    except Exception as e:
        return {"detail": "fail", "message": str(e)}


@app.post("/get_batch_status")
async def get_batch_status(payload: schemas.GetBatchStatusRequest):
    try:
        st = get_batch_status_helper(payload.batch_job_id)
        print(st)
        return {"status": get_batch_status_helper(payload.batch_job_id)}
    except openai.APIConnectionError as e:
        print(f"Connection error: {e}")
        # Wait before retrying
        time.sleep(60)  # Wait 1 minute
        raise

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
        batch_id = db.query(models.Batch).filter(models.Batch.chat_id == payload.chat_id).first().id if db.query(models.Batch).filter(models.Batch.chat_id == payload.chat_id).first() else None
        if batch_id:
            # delete batch from db
            db.query(models.BatchItem).filter(models.BatchItem.batch_id == batch_id).delete(synchronize_session=False)

            db.query(models.Batch).filter(models.Batch.id == batch_id).delete(synchronize_session=False)
            # delete batch items that are related to the batch
            # delete the folders
            folder_path = str(BATCH_DIR) + "/batch_" + str(batch_id)
            if os.path.exists(folder_path):
                shutil.rmtree(folder_path)
                print("Folder deleted")
        db.commit()
        return {"detail": "success", "rubric": md_rubric}
    except Exception as e:
        print(str(e))
        return {"detail": "fail", "message": str(e)}
    finally:
        db.close()
    

    
@app.post("/generate_batch_item_report")
async def generate_batch_item_report(request: Request, db : Session = Depends(get_db)):
    try:
        data = await request.json()
        batch_item_id = data["batch_item_id"]
        chat_id = data["chat_id"]
        db_chat = db.query(models.Chat).filter(models.Chat.id == chat_id).first()
        resume_file_path = data["resume_file_path"]
        if resume_file_path.endswith(".pdf"):
            resume_text = extract_text_from_pdf_stream(resume_file_path)
        elif resume_file_path.endswith(".docx") or resume_file_path.endswith(".docm"):
            resume_text = extract_text_from_word(resume_file_path)
        else:
            raise Exception("Invalid format")
        db_batch_item = db.query(models.BatchItem).filter(models.BatchItem.id == batch_item_id).first()
        prompt_for_full_generation = prompt_for_longer_reports(db_chat.rubric, db_chat.job_description, db_batch_item.candidate_name, db_batch_item.score, db_batch_item.decision, db_batch_item.summary, resume_text)
        response, total_tokens = generate_resume_report_from_prompt(prompt_for_full_generation)
        db_batch_item.md_report = response
        new_total_tokens = db_batch_item.tokens + total_tokens
        db_batch_item.tokens = db_batch_item.tokens + total_tokens
        db.commit()
        return {"detail": "success", "md_report": response, "new_total_tokens": new_total_tokens}
    except Exception as e:
        print( str(e))
        return {"detail" : "fail", "message": str(e)}
    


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
            batch_id = local_db.query(models.Batch).filter(models.Batch.chat_id == payload.chat_id).first().id if local_db.query(models.Batch).filter(models.Batch.chat_id == payload.chat_id).first() else None
            if batch_id:
                local_db.query(models.BatchItem).filter(models.BatchItem.batch_id == batch_id).delete(synchronize_session=False)
                # delete batch from db
                local_db.query(models.Batch).filter(models.Batch.id == batch_id).delete(synchronize_session=False)
                # delete batch items that are related to the batch
                
                # delete the folders
                folder_path = str(BATCH_DIR) + "/batch_" + str(batch_id)
                if os.path.exists(folder_path):
                    shutil.rmtree(folder_path)
                    print("Folder deleted")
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
    for chat in chats:
        data = {c.name: getattr(chat, c.name) for c in chat.__table__.columns}

        # Add relationships manually
        data["batch"] = getattr(chat, "batch", None)
        data["resumes"] = getattr(chat, "resumes", [])

        pprint(data)

    if(len(chats) == 0):
        new_chat = models.Chat()
        db.add(new_chat)
        db.commit()
        db.refresh(new_chat)
        chats = db.query(models.Chat).all()
    return chats

@app.post("/get_batch_items_per_batch", response_model= schemas.Batch)
async def get_batch_items_per_batch(payload: schemas.BatchRequest, db : Session = Depends(get_db)):
    batch = db.query(models.Batch).filter(models.Batch.chat_id == payload.chat_id).first()
    if not batch:
        raise HTTPException(status_code=404, detail="Batch not found")
    return batch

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
        batch_id = db.query(models.Batch).filter(models.Batch.chat_id == payload.chat_id).first().id if db.query(models.Batch).filter(models.Batch.chat_id == payload.chat_id).first() else None
        if batch_id:
            db.query(models.BatchItem).filter(models.BatchItem.batch_id == batch_id).delete(synchronize_session=False)
            # delete batch from db
            db.query(models.Batch).filter(models.Batch.id == batch_id).delete(synchronize_session=False)
            # delete batch items that are related to the batch
            
            # delete the folders
            folder_path = str(BATCH_DIR) + "/batch_" + str(batch_id)
            if os.path.exists(folder_path):
                shutil.rmtree(folder_path)
                print("Folder deleted")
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
        batch_id = db.query(models.Batch).filter(models.Batch.chat_id == payload.chat_id).first().id if db.query(models.Batch).filter(models.Batch.chat_id == payload.chat_id).first() else None
        if batch_id:
            db.query(models.BatchItem).filter(models.BatchItem.batch_id == batch_id).delete(synchronize_session=False)
            # delete batch from db
            db.query(models.Batch).filter(models.Batch.id == batch_id).delete(synchronize_session=False)
            # delete batch items that are related to the batch
            
            # delete the folders
            folder_path = str(BATCH_DIR)  + "/batch_" + str(batch_id)
            if os.path.exists(folder_path):
                shutil.rmtree(folder_path)
                print("Folder deleted")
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
        batch_id = db.query(models.Batch).filter(models.Batch.chat_id == payload.chat_id).first().id if db.query(models.Batch).filter(models.Batch.chat_id == payload.chat_id).first() else None
        if batch_id:
            db.query(models.BatchItem).filter(models.BatchItem.batch_id == batch_id).delete(synchronize_session=False)
            # delete batch from db
            db.query(models.Batch).filter(models.Batch.id == batch_id).delete(synchronize_session=False)
            # delete batch items that are related to the batch
            
            # delete the folders
            folder_path = str(BATCH_DIR) + "/batch_" + str(batch_id)
            if os.path.exists(folder_path):
                shutil.rmtree(folder_path)
                print("Folder deleted")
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
async def delete_chat(payload: schemas.DeleteChatRequest, db: Session = Depends(get_db)):
    try:
        print("chat id is " + str(payload.chat_id))
        db_chat = db.query(models.Chat).filter(models.Chat.id == payload.chat_id).first()
        
        if db_chat is None:
            raise HTTPException(status_code=404, detail="Chat not found")
        
        # Delete related resumes
        db.query(models.Resume).filter(models.Resume.chat_id == payload.chat_id).delete(synchronize_session=False)
        
        # Delete batch items and batch
        batch = db.query(models.Batch).filter(models.Batch.chat_id == payload.chat_id).first()
        if batch:
            batch_id = batch.id
            db.query(models.BatchItem).filter(models.BatchItem.batch_id == batch_id).delete(synchronize_session=False)
            db.query(models.Batch).filter(models.Batch.chat_id == payload.chat_id).delete(synchronize_session=False)
            batch_folder = os.path.join(BATCH_DIR, f"batch_{batch_id}")
            if os.path.exists(batch_folder):
                shutil.rmtree(batch_folder)
        
        db.delete(db_chat)
        
        db.commit()
        
        return {"detail": "success"}
    except Exception as e:
        db.rollback()
        tb.print_exc()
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
        batch_id = db.query(models.Batch).filter(models.Batch.chat_id == payload.chat_id).first().id if db.query(models.Batch).filter(models.Batch.chat_id == payload.chat_id).first() else None
        if batch_id:
            db.query(models.BatchItem).filter(models.BatchItem.batch_id == batch_id).delete(synchronize_session=False)
            # delete batch from db
            db.query(models.Batch).filter(models.Batch.id == batch_id).delete(synchronize_session=False)
            # delete batch items that are related to the batch
            
            # delete the folders
            folder_path = str(BATCH_DIR) + "/batch_" + str(batch_id)
            if os.path.exists(folder_path):
                shutil.rmtree(folder_path)
                print("Folder deleted")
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
    
@app.post("/download_batch_item_report")
async def download_batch_item_report(payload: schemas.DownloadBatchItemReport ,db : Session = Depends(get_db)):
    try:
        db_batch_item = db.query(models.BatchItem).filter(models.BatchItem.id == payload.batch_item_id).first()
        md_report = db_batch_item.md_report
        pdf_filename = f"data/converted_files/{uuid.uuid4()}.pdf"
        md_filename = f"data/converted_files/{uuid.uuid4()}.md"
        with open(md_filename, "w", encoding="utf-8") as f:
            f.write(md_report)
        converter = Converter()
        converter.convert(file_path=md_filename, output_path=pdf_filename, title="test")
        os.unlink(md_filename)
        return FileResponse(pdf_filename, media_type="application/pdf", filename="converted.pdf")
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/convert_mds_to_pdfs")
async def convert_md_to_pdf(payload: schemas.ConvertMultipleMdsToPdfsRequest, db : Session = Depends(get_db)):
    md_files = []
    pdf_files = []
    zip_filename = None
    try:
        list_of_md = []
        # output_files = []
        for batch_item_id in payload.batch_items:
            db_batch_item = db.query(models.BatchItem).filter(models.BatchItem.id == batch_item_id).first()
            list_of_md.append(db_batch_item.md_report)
        
        for md in list_of_md:
            pdf_filename = f"data/converted_files/{uuid.uuid4()}.pdf"
            md_filename = f"data/converted_files/{uuid.uuid4()}.md"
            with open(md_filename, "w", encoding="utf-8") as f:
                f.write(md)
            converter = Converter()
            converter.convert(file_path=md_filename, output_path=pdf_filename, title="test")
            md_files.append(md_filename)
            os.unlink(md_filename)
            # output_files.append(pdf_filename)
            pdf_files.append(pdf_filename)
        
        zip_filename = f"data/converted_files/{uuid.uuid4()}.zip"
        with zipfile.ZipFile(zip_filename, "w") as zipf:
            for pdf in pdf_files:
                zipf.write(pdf, arcname=os.path.basename(pdf))

        return FileResponse(zip_filename, media_type="application/zip", filename="converted_files.zip")

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    
    finally:
        # Cleanup markdown and pdf files
        for path in pdf_files:
            try:
                os.remove(path)
            except FileNotFoundError:
                pass

        # Optionally, also remove the zip file after sending if you don't need to keep it
        if zip_filename and os.path.exists(zip_filename):
            try:
                os.remove(zip_filename)
            except FileNotFoundError:
                pass
    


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
        # resume_pdf_content = extract_text_from_pdf_stream(str(UPLOAD_DIR)+"/"+db_resume.file_path)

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
    


# @app.post("/trigger_async_postprocessing")
# async def trigger_async_postprocessing(payload: schemas.TriggerPostProcessingRequest, db: Session = Depends(get_db)):
#     try:
#         job_list = []
#         client = OpenAI()
#         original_filenames = payload.original_file_names
#         batch_job = client.batches.retrieve(payload.batch_job_id)
#         print(f"Batch Job ID: {payload.batch_job_id}")
#         print(f"Batch Status: {batch_job.status}")
#         print(f"Output File ID: {batch_job.output_file_id}")
#         print(f"Error File ID: {batch_job.error_file_id}")
#         print(f"Request Counts: {batch_job.request_counts}")
#         print(f"Full Batch Object: {batch_job}")

#         if batch_job.error_file_id:
#             try:
#                 error_content = client.files.content(batch_job.error_file_id).content
#                 error_file_name = str(BATCH_DIR) + "/batch_9"  + "/error_file.jsonl"
                
#                 # Create directory if it doesn't exist
#                 os.makedirs(os.path.dirname(error_file_name), exist_ok=True)
                
#                 with open(error_file_name, 'wb') as file:
#                     file.write(error_content)
                
#                 print(f"Error file downloaded to: {error_file_name}")
                
#                 # Parse and print errors
#                 with open(error_file_name, 'r') as file:
#                     print("\n=== ERROR FILE CONTENTS ===")
#                     for line in file:
#                         error_obj = json.loads(line.strip())
#                         print(json.dumps(error_obj, indent=2))
#                     print("=== END ERROR FILE ===\n")
                    
#             except Exception as e:
#                 print(f"Could not download error file: {str(e)}")

#         result_file_id = batch_job.output_file_id
#         result = client.files.content(result_file_id).content
#         batch_db = db.query(models.Batch).filter(models.Batch.chat_id == payload.chat_id).first()
#         result_file_name = str(BATCH_DIR) + "/batch_" + str(batch_db.id) + "/output_file"
#         print(result_file_name)
#         with open(result_file_name, 'wb') as file:
#             file.write(result)
#         results = []
#         with open(result_file_name, 'r') as file:
#             for line in file:
#                 json_object = json.loads(line.strip())
#                 results.append(json_object)

#         for res in results:
#             if "error" in res:
#                 continue
#             custom_id = res.get("custom_id")
#             if not custom_id:
#                 continue
#             try:
#                 index = int(custom_id.split("-")[1])
#                 original_filename = original_filenames[index]
#             except (IndexError, ValueError) as e:
#                 print(f"Error parsing custom_id: {custom_id}, error: {e}")
#                 continue
#             content = res["response"]["body"]["choices"][0]["message"]["content"]
#             print("content is \n", content)
#             db_batch_item = models.BatchItem(
#                 batch_id = batch_db.id,
#                 md_report = content
                
#             )
#             db.add(db_batch_item)
#             db.flush()
            
#             db_job = models.Jobs(
#                 batch_item_id = db_batch_item.id,
#                 original_file_name = original_filename
#             )
#             db.add(db_job)
#             db.commit()  # Commit both together
#             db.refresh(db_job)
#             asyncio.create_task(post_processing_async_process(db_job.id, db_batch_item.id))
#             job_list.append(db_job)
#             print(job_list)
#         return {"detail": "success", "job_list": job_list}
#     except Exception as e:
#         tb.print_exc()
#         return {"detail": "fail", "message": str(e)}
    



@app.post("/trigger_async_postprocessing")
async def trigger_async_postprocessing(payload: schemas.TriggerPostProcessingRequest, db: Session = Depends(get_db)):
    try:
        job_response_list = []
        print("=== STARTING trigger_async_postprocessing ===")
        job_list = []
        client = OpenAI()
        original_filenames = payload.original_file_names
        print(f"Original filenames: {original_filenames}")
        
        batch_job = client.batches.retrieve(payload.batch_job_id)
        print(f"Batch Job ID: {payload.batch_job_id}")
        print(f"Batch Status: {batch_job.status}")
        print(f"Output File ID: {batch_job.output_file_id}")
        print(f"Error File ID: {batch_job.error_file_id}")
        print(f"Request Counts: {batch_job.request_counts}")
        print(f"Full Batch Object: {batch_job}")

        if batch_job.error_file_id:
            try:
                error_content = client.files.content(batch_job.error_file_id).content
                error_file_name = str(BATCH_DIR) + "/batch_9" + "/error_file.jsonl"
                
                os.makedirs(os.path.dirname(error_file_name), exist_ok=True)
                
                with open(error_file_name, 'wb') as file:
                    file.write(error_content)
                
                print(f"Error file downloaded to: {error_file_name}")
                
                with open(error_file_name, 'r') as file:
                    print("\n=== ERROR FILE CONTENTS ===")
                    for line in file:
                        error_obj = json.loads(line.strip())
                        print(json.dumps(error_obj, indent=2))
                    print("=== END ERROR FILE ===\n")
                    
            except Exception as e:
                print(f"Could not download error file: {str(e)}")

        print("=== RETRIEVING RESULT FILE ===")
        result_file_id = batch_job.output_file_id
        print(f"Result file ID: {result_file_id}")
        
        result = client.files.content(result_file_id).content
        print(f"Result content length: {len(result)}")
        
        print("=== QUERYING BATCH FROM DB ===")
        batch_db = db.query(models.Batch).filter(models.Batch.chat_id == payload.chat_id).first()
        
        if not batch_db:
            print(f"ERROR: No batch found for chat_id: {payload.chat_id}")
            return {"detail": "fail", "message": f"No batch found for chat_id: {payload.chat_id}"}
        
        print(f"Found batch_db with id: {batch_db.id}")
        
        result_file_name = str(BATCH_DIR) + "/batch_" + str(batch_db.id) + "/output_file"
        print(f"Result file name: {result_file_name}")
        
        # Create directory if it doesn't exist
        os.makedirs(os.path.dirname(result_file_name), exist_ok=True)
        
        with open(result_file_name, 'wb') as file:
            file.write(result)
        print(f"Result file written successfully")
        
        print("=== PARSING RESULTS ===")
        results = []
        with open(result_file_name, 'r') as file:
            for line in file:
                json_object = json.loads(line.strip())
                results.append(json_object)
        
        print(f"Total results parsed: {len(results)}")

        print("=== PROCESSING RESULTS ===")
        for idx, res in enumerate(results):
            print(f"\n--- Processing result {idx + 1}/{len(results)} ---")
            
            if res.get("error"):
                print(f"Skipping result {idx} due to error: {res.get('error')}")
                continue
                
            custom_id = res.get("custom_id")
            print(f"Custom ID: {custom_id}")
            
            if not custom_id:
                print(f"Skipping result {idx} - no custom_id")
                continue
                
            try:
                index = int(custom_id.split("-")[1])
                print(f"Parsed index: {index}")
                
                if index >= len(original_filenames):
                    print(f"ERROR: Index {index} out of range for original_filenames (length: {len(original_filenames)})")
                    continue
                    
                original_filename = original_filenames[index]
                print(f"Original filename: {original_filename}")
                
            except (IndexError, ValueError) as e:
                print(f"Error parsing custom_id: {custom_id}, error: {e}")
                continue
            
            print("Extracting content...")
            try:
                content = res["response"]["body"]["choices"][0]["message"]["content"]
                print(f"Content extracted, length: {len(content)}")
            except (KeyError, IndexError) as e:
                print(f"ERROR extracting content: {e}")
                print(f"Response structure: {res}")
                continue
            
            print("Creating BatchItem...")
            db_batch_item = models.BatchItem(
                batch_id=batch_db.id,
                md_report=content
            )
            db.add(db_batch_item)
            print("BatchItem added to session")
            
            db.flush()
            print(f"BatchItem flushed, ID: {db_batch_item.id}")
            
            print("Creating Job...")
            db_job = models.Jobs(
                batch_item_id=db_batch_item.id,
                original_file_name=original_filename
            )
            db.add(db_job)
            print("Job added to session")
            
            db.commit()
            print(f"Committed to DB - Job ID: {db_job.id}, BatchItem ID: {db_batch_item.id}")
            
     
            
            # background_tasks.add_task(post_processing_async_process, db_job.id, db_batch_item.id)
            # print(f"Background task scheduled for job {db_job.id}")
            asyncio.create_task(post_processing_async_process(db_job.id, db_batch_item.id))
            print(f"Async task created for job {db_job.id}")


            job_response_list.append({
                "id": db_job.id,
                "batch_item_id": db_batch_item.id,
                "original_file_name": db_job.original_file_name,
                "state_message": db_job.state_message,
                "percentage": db_job.percentage
            })
            # job_list.append(db_job)
            print(f"Job added to job_list. Current job_list length: {len(job_list)}")
            
        print(f"\n=== FINAL JOB LIST (length: {len(job_list)}) ===")
        print(job_list)
        
        return {"detail": "success", "job_list": job_response_list}
        
    except Exception as e:
        print(f"\n!!! EXCEPTION CAUGHT !!!")
        print(f"Exception type: {type(e).__name__}")
        print(f"Exception message: {str(e)}")
        tb.print_exc()
        return {"detail": "fail", "message": str(e)}



# def post_processing_async_process(job_id, batch_item_id):
#     db = SessionLocal()
#     try:
#         print(f"post_processing_async_process has been triggered for job id {job_id}")
#         db_job = db.query(models.Jobs).filter(models.Jobs.id == job_id).first()
#         db_batch_item = db.query(models.BatchItem).filter(models.BatchItem.id == batch_item_id).first()
        
#         if not db_job or not db_batch_item:
#             print(f"Job {job_id} or BatchItem {batch_item_id} not found")
#             return
            
#         db_job.state_message = "Started Parsing"
#         db_job.percentage = 10
#         db.commit()
        
#         parsed_dict = parse_resume_report(db_batch_item.md_report)
        
#         db_job.state_message = "Done Parsing"
#         db_job.percentage = 40
#         db.commit()
#         time.sleep(5)
        
#         db_job.state_message = "Saving"
#         db_job.percentage = 50
#         db.commit()
        
#         db_batch_item.candidate_name = parsed_dict["name"]
#         db_batch_item.decision = parsed_dict["decision"]
#         db_batch_item.score = parsed_dict["total_score"]
#         db_batch_item.summary = parsed_dict["reasoning"]
#         db.commit()
        
#         db_job.state_message = "Saved"
#         db_job.percentage = 90
#         db.commit()
#         time.sleep(5)
        
#         db_job.state_message = "Complete"
#         db_job.percentage = 100
#         db.commit()
#         time.sleep(60)
        
#         db.delete(db_job)
#         db.commit()
#     except Exception as e:
#         tb.print_exc()
#         db_job.state_message = "Failed"
#         db.commit()
#         time.sleep(60)
#         db.delete(db_job)
#         db.delete(db_batch_item)
#         db.commit()
#     finally:
#         db.close()



import asyncio

# async def post_processing_async_process(job_id, batch_item_id):  # ✅ Make it async
#     db = SessionLocal()
#     try:
#         print(f"post_processing_async_process has been triggered for job id {job_id}")
#         db_job = db.query(models.Jobs).filter(models.Jobs.id == job_id).first()
#         db_batch_item = db.query(models.BatchItem).filter(models.BatchItem.id == batch_item_id).first()
        
#         if not db_job or not db_batch_item:
#             print(f"Job {job_id} or BatchItem {batch_item_id} not found")
#             return
            
#         db_job.state_message = "Started Parsing"
#         db_job.percentage = 10
#         db.commit()
        
#         parsed_dict = parse_resume_report(db_batch_item.md_report)
        
#         db_job.state_message = "Done Parsing"
#         db_job.percentage = 40
#         db.commit()
#         await asyncio.sleep(5)  # ✅ Use asyncio.sleep instead of time.sleep
        
#         db_job.state_message = "Saving"
#         db_job.percentage = 50
#         db.commit()
        
#         db_batch_item.candidate_name = parsed_dict["name"]
#         db_batch_item.decision = parsed_dict["decision"]
#         db_batch_item.score = parsed_dict["total_score"]
#         db_batch_item.summary = parsed_dict["reasoning"]
#         db.commit()
        
#         db_job.state_message = "Saved"
#         db_job.percentage = 90
#         db.commit()
#         await asyncio.sleep(5)  # ✅ Use asyncio.sleep
        
#         db_job.state_message = "Complete"
#         db_job.percentage = 100
#         db.commit()
#         await asyncio.sleep(60)  # ✅ Use asyncio.sleep
        
#         db.delete(db_job)
#         db.commit()
#     except Exception as e:
#         tb.print_exc()
#         try:
#             if db_job:
#                 db_job.state_message = "Failed"
#                 db.commit()
#                 await asyncio.sleep(60)  # ✅ Use asyncio.sleep
#                 db.delete(db_job)
#             if db_batch_item:
#                 db.delete(db_batch_item)
#             db.commit()
#         except Exception as cleanup_error:
#             print(f"Error during cleanup: {cleanup_error}")
#             db.rollback()
#     finally:
#         db.close()




# async def post_processing_async_process(job_id_in, batch_item_id, chat_id):
#     # ✅ Create a new session using run_in_executor for DB operations
#     loop = asyncio.get_event_loop()
#     main_loop = asyncio.get_running_loop()
#     def run_blocking_process():
#         db = SessionLocal()
#         try:
#             print(f"post_processing_async_process has been triggered for job id {job_id_in}")
#             db_job = db.query(models.Jobs).filter(models.Jobs.id == job_id_in).first()
#             db_batch_item = db.query(models.BatchItem).filter(models.BatchItem.id == batch_item_id).first()
            
#             if not db_job or not db_batch_item:
#                 print(f"Job {job_id_in} or BatchItem {batch_item_id} not found")
#                 return
                
#             db_job.state_message = "Started Parsing"
#             db_job.percentage = 10
#             db.commit()
#             job = {
#                         "id": db_job.id,
#                         "batch_item_id": db_batch_item.id,
#                         "original_file_name": db_job.original_file_name,
#                         "state_message": db_job.state_message,
#                         "percentage": db_job.percentage
#                     }
#             main_loop.call_soon_threadsafe(
#             lambda: asyncio.create_task(broadcast_update({
#                 "chat_id": chat_id,
#                 "state_message": "post processing individual",
#                 "job": job
#             }))
#             )
            
#             parsed_dict = parse_resume_report(db_batch_item.md_report)
            
#             db_job.state_message = "Done Parsing"
#             db_job.percentage = 40
#             db.commit()
#             job = {
#                         "id": db_job.id,
#                         "batch_item_id": db_batch_item.id,
#                         "original_file_name": db_job.original_file_name,
#                         "state_message": db_job.state_message,
#                         "percentage": db_job.percentage
#                     }
#             main_loop.call_soon_threadsafe(
#             lambda: asyncio.create_task(broadcast_update({
#                 "chat_id": chat_id,
#                 "state_message": "post processing individual",
#                 "job": job
#             }))
#             )
#             time.sleep(5)
            
#             db_job.state_message = "Saving"
#             db_job.percentage = 50
#             db.commit()
#             job = {
#                         "id": db_job.id,
#                         "batch_item_id": db_batch_item.id,
#                         "original_file_name": db_job.original_file_name,
#                         "state_message": db_job.state_message,
#                         "percentage": db_job.percentage
#                     }
#             main_loop.call_soon_threadsafe(
#             lambda: asyncio.create_task(broadcast_update({
#                 "chat_id": chat_id,
#                 "state_message": "post processing individual",
#                 "job": job
#             }))
#             )
#             db_batch_item.candidate_name = parsed_dict["name"]
#             db_batch_item.decision = parsed_dict["decision"]
#             db_batch_item.score = parsed_dict["total_score"]
#             db_batch_item.summary = parsed_dict["reasoning"]
#             db.commit()
            
#             db_job.state_message = "Saved"
#             db_job.percentage = 90
#             db.commit()
#             job = {
#                         "id": db_job.id,
#                         "batch_item_id": db_batch_item.id,
#                         "original_file_name": db_job.original_file_name,
#                         "state_message": db_job.state_message,
#                         "percentage": db_job.percentage
#                     }
#             main_loop.call_soon_threadsafe(
#             lambda: asyncio.create_task(broadcast_update({
#                 "chat_id": chat_id,
#                 "state_message": "post processing individual",
#                 "job": job
#             }))
#             )
#             time.sleep(5)
            
#             db_job.state_message = "Complete"
#             db_job.percentage = 100
#             db.commit()
#             job = {
#                         "id": db_job.id,
#                         "batch_item_id": db_batch_item.id,
#                         "original_file_name": db_job.original_file_name,
#                         "state_message": db_job.state_message,
#                         "percentage": db_job.percentage
#                     }
#             main_loop.call_soon_threadsafe(
#             lambda: asyncio.create_task(broadcast_update({
#                 "chat_id": chat_id,
#                 "state_message": "post processing individual",
#                 "job": job
#             }))
#             )
#             time.sleep(60)
#             job_id = db_job.id
#             db.delete(db_job)
#             db.commit()
#             main_loop.call_soon_threadsafe(
#             lambda: asyncio.create_task(broadcast_update({
#                 "chat_id": chat_id,
#                 "state_message": "post processing individual complete",
#                 "job_id": job_id
#             }))
#             )

#         except Exception as e:
#             tb.print_exc()
#             try:
#                 if db_job:
#                     db_job.state_message = "Failed"
#                     db.commit()
#                     job_id = db_job.id
#                     main_loop.call_soon_threadsafe(
#                     lambda: asyncio.create_task(broadcast_update({
#                         "chat_id": chat_id,
#                         "state_message": "post processing individual failed",
#                         "job_id": job_id
#                     }))
#                     )
#                     time.sleep(60)
#                     db.delete(db_job)
#                 if db_batch_item:
#                     db.delete(db_batch_item)
#                 db.commit()
#             except Exception as cleanup_error:
#                 print(f"Error during cleanup: {cleanup_error}")
#                 db.rollback()
#         finally:
#             db.close()

#         # except Exception as e:
#         #     tb.print_exc()
#         #     try:
#         #         if db_job:
#         #             db_job.state_message = "Failed"
#         #             db.commit()
#         #             time.sleep(60)
#         #             db.delete(db_job)
#         #         if db_batch_item:
#         #             db.delete(db_batch_item)
#         #         db.commit()
#         #     except Exception as cleanup_error:
#         #         print(f"Error during cleanup: {cleanup_error}")
#         #         db.rollback()
#         # finally:
#         #     db.close()
    
#     # ✅ Run blocking operations in thread pool to avoid blocking event loop
#     await loop.run_in_executor(None, run_blocking_process)

from concurrent.futures import ThreadPoolExecutor

# Limit concurrency globally
executor = ThreadPoolExecutor(max_workers=5)

async def post_processing_async_process(job_id_in, batch_item_id, chat_id):
    """
    Runs post-processing for one job safely in async context.
    Uses a background thread for blocking DB and CPU operations,
    and communicates updates back to the main asyncio loop.
    """

    # ✅ Get reference to the current (main) event loop
    loop = asyncio.get_running_loop()

    # ✅ Define the blocking logic inside a regular function
    #    This will be executed inside a background thread to avoid blocking async tasks.
    def run_blocking_process(chat_id):
        db = SessionLocal()
        try:
            print(f"post_processing_async_process triggered for job {job_id_in}")

            # --- DB Fetching ---
            db_job = db.query(models.Jobs).filter(models.Jobs.id == job_id_in).first()
            db_batch_item = db.query(models.BatchItem).filter(models.BatchItem.id == batch_item_id).first()
            db_active_batch = db.query(models.ActiveBatchStates).filter(models.ActiveBatchStates.chat_id == chat_id).first()

            if not db_job or not db_batch_item:
                print(f"Job {job_id_in} or BatchItem {batch_item_id} not found")
                return

            # --- Update 1: Started Parsing ---
            db_job.state_message = "Started Parsing"
            db_job.percentage = 10
            db.commit()

            job = {
                "id": db_job.id,
                "batch_item_id": db_batch_item.id,
                "original_file_name": db_job.original_file_name,
                "state_message": db_job.state_message,
                "percentage": db_job.percentage
            }

            # ✅ Safe cross-thread async call
            loop.call_soon_threadsafe(
                lambda: asyncio.create_task(
                    broadcast_update({
                        "chat_id": chat_id,
                        "state_message": "post processing individual",
                        "job": job
                    })
                )
            )

            # --- Parsing ---
            parsed_dict = parse_resume_report(db_batch_item.md_report)

            db_job.state_message = "Done Parsing"
            db_job.percentage = 40
            db.commit()

            job["state_message"] = db_job.state_message
            job["percentage"] = db_job.percentage

            loop.call_soon_threadsafe(
                lambda: asyncio.create_task(
                    broadcast_update({
                        "chat_id": chat_id,
                        "state_message": "post processing individual",
                        "job": job
                    })
                )
            )

            # ✅ Previously: time.sleep(5) → BLOCKED event loop
            # ✅ Now we’ll use asyncio.sleep after we exit the thread
            #    So, we remove sleep here from the blocking section.

            # --- Saving step ---
            db_job.state_message = "Saving"
            db_job.percentage = 50
            db.commit()

            job["state_message"] = db_job.state_message
            job["percentage"] = db_job.percentage

            loop.call_soon_threadsafe(
                lambda: asyncio.create_task(
                    broadcast_update({
                        "chat_id": chat_id,
                        "state_message": "post processing individual",
                        "job": job
                    })
                )
            )

            # Update BatchItem data
            db_batch_item.candidate_name = parsed_dict["name"]
            db_batch_item.decision = parsed_dict["decision"]
            db_batch_item.score = parsed_dict["total_score"]
            db_batch_item.summary = parsed_dict["reasoning"]
            db.commit()

            # --- Mark complete ---
            db_job.state_message = "Complete"
            db_job.percentage = 100
            db.commit()

            job["state_message"] = db_job.state_message
            job["percentage"] = db_job.percentage

            loop.call_soon_threadsafe(
                lambda: asyncio.create_task(
                    broadcast_update({
                        "chat_id": chat_id,
                        "state_message": "post processing individual",
                        "job": job
                    })
                )
            )

            # ✅ Delete job after completion
            job_id = db_job.id
            db.delete(db_job)
            db.commit()

            loop.call_soon_threadsafe(
                lambda: asyncio.create_task(
                    broadcast_update({
                        "chat_id": chat_id,
                        "state_message": "post processing individual complete",
                        "job_id": job_id
                    })
                )
            )
            active_jobs = db.query(models.Jobs).filter(models.Jobs.chat_id == chat_id).all()
            if len(active_jobs) == 0:
                from sqlalchemy.orm import joinedload
                batch = db.query(models.Batch).options(joinedload(models.Batch.batch_items)).filter(models.Batch.chat_id == chat_id).first()
                if not batch:
                    print("❌ Batch not found for final fetch")
                    raise HTTPException(status_code=404, detail="Batch not found")
                batch_dict = {
                                "id": batch.id,
                                "chat_id": batch.chat_id,
                                "number_of_items": batch.number_of_items,
                            "batch_items": [
                        {
                            "id": item.id,
                            "batch_id": item.batch_id,
                            # "md_report": item.md_report,
                            "candidate_name": item.candidate_name,
                            "score": item.score,
                            "decision": item.decision,
                            "summary": item.summary
                        }
                        for item in batch.batch_items
                    ] if batch.batch_items else [],
                    
                            }
                 
                loop.call_soon_threadsafe(
                        lambda: asyncio.create_task(
                            broadcast_update({
                    "chat_id": chat_id, 
                    "state_message": "batch fetch", 
                    "batch": batch_dict
                })
                        )
                    )
                db.delete(db_active_batch)
                db.commit()
                print("✅ Cleanup complete")
                
                print("\n" + "="*80)
                print("✅ BATCH_UPLOAD COMPLETED SUCCESSFULLY")
                print("="*80 + "\n")

        except Exception as e:
            tb.print_exc()
            try:
                if db_job:
                    db_job.state_message = "Failed"
                    db.commit()
                    job_id = db_job.id
                    loop.call_soon_threadsafe(
                        lambda: asyncio.create_task(
                            broadcast_update({
                                "chat_id": chat_id,
                                "state_message": "post processing individual failed",
                                "job_id": job_id
                            })
                        )
                    )
                    db.delete(db_job)
                if db_batch_item:
                    db.delete(db_batch_item)
                db.commit()

            except Exception as cleanup_error:
                print(f"Error during cleanup: {cleanup_error}")
                db.rollback()
        finally:
            db.close()
    

    # ✅ Run the blocking DB + CPU logic in a background thread
    await loop.run_in_executor(executor, run_blocking_process, chat_id)

    # ✅ Non-blocking sleeps after the background work if needed
    # These are safe now because they run in the async event loop
    await asyncio.sleep(5)   # simulate short delay before next broadcast if desired
    await asyncio.sleep(60)  # longer post-cleanup delay if required