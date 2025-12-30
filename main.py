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



clients: Set[WebSocket] = set()
client_info: Dict[WebSocket, 'ClientInfo'] = {}
clients_lock = asyncio.Lock()



class ClientInfo:
    def __init__(self):
        self.snapshot_in_progress = True
        self.queue = asyncio.Queue()
        self.lock = asyncio.Lock()  # per-client lock
        self.last_ping = asyncio.get_event_loop().time()
        self.connection_active = True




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
    result = []
    for chat in chats:
        data = {c.name: getattr(chat, c.name) for c in chat.__table__.columns}

        # Add relationships manually
        data["batch"] = getattr(chat, "batch", None)
        data["resumes"] = getattr(chat, "resumes", [])
        active_batch_state = db.query(models.ActiveBatchStates).filter(models.ActiveBatchStates.chat_id == chat.id).first()
        if active_batch_state:
            data["activeBatchState"] = active_batch_state.state_message
        else:
            data["activeBatchState"] = None

        pprint(data)
        result.append(data)

    if(len(chats) == 0):
        new_chat = models.Chat()
        db.add(new_chat)
        db.commit()
        db.refresh(new_chat)
        chats = db.query(models.Chat).all()
        return chats
    return result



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
    






