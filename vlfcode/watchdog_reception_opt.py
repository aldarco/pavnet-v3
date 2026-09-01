# Processing code for the V3 using a watchdog
# this code is called by the receiver code
# after the extraction of the amplitudes these vales are sent to the DB

import sys
import os
import time
import shutil
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import pandas as pd
import json
import argparse
import datetime
from watchdog.events import FileSystemEventHandler
from watchdog.observers import Observer
from collections import deque
from pathlib import Path
from concurrent.futures import ProcessPoolExecutor, as_completed
import multiprocessing
import logging

# print(Path(__file__).parent)
filepath = str(Path(__file__).parent)
sys.path.append(filepath)
logging.basicConfig(filename=f'{filepath}/logs/worker.log', level=logging.DEBUG)
logging.debug(f"[Debug] process_and_move {filepath}")

try:
    from . import utils
    from . import process_file
    from .sendtodb import DBClient
except (ModuleNotFoundError, ImportError):
    import utils
    import process_file
    from sendtodb import DBClient

import logging




# logs
logging.basicConfig(
    filename=str(Path(__file__).parent / 'logs/watchdog_reception.log'),
    filemode='a', # 'a' appends to the file
    level=logging.ERROR, # Only log ERROR and CRITICAL messages
    format='%(asctime)s - %(levelname)s - %(message)s'
)

# define the stations
STATIONS = ["PIU", "PLO", "AQP"]


class FileHandler(FileSystemEventHandler):
    '''
    Arrival dir is the path where datafiles arrive from the RedPitaya.
    Inside this Arrival dir, the processed and failed dir are created.
    '''
    def __init__(self, arrival_dir, key, localdbname="localdbname.db", 
                processed_dir=None, failed_dir=None, datafmt=".bin", 
                loc=None, nfiles_pending=np.inf):
        # arrival_dir: path where datafiles arrive from RP
        # subfolders processed and failed are created inside this path
        self.arrival_dir        = arrival_dir
        self.key                = key
        #self.processed_dir      = os.path.join(arrival_dir, "processed")    if not processed_dir    else processed_dir
        self.processed_dir      = os.path.join(arrival_dir, "processed")    if not processed_dir    else processed_dir
        self.failed_dir         = os.path.join(arrival_dir, "failed")       if not processed_dir       else os.path.join(processed_dir, "failed")
        
        self.datafmt            = datafmt
        self.latest_processed   = deque([],5)
        self.counter            = 0
        self.loc                = key if not loc else loc
        self.db_client          = DBClient(self.loc, localdbname) # integrates remote and local (for unloaded data)
        os.makedirs(self.failed_dir, exist_ok=True)
        os.makedirs(self.processed_dir, exist_ok=True)
        # define the format of datafiles
        if  self.datafmt == ".bin":
            self.processf = process_file.process_channels
        elif self.datafmt==".tar.gz":
            self.v2p = process_file.processorv2(npts=4096)
            self.processf = self.v2p.process
        else:
            raise("Unknown data format.")
            sys.exit(1)
        self.nfiles_pending = nfiles_pending

    def process_and_move(self, filepath):
        '''
        Process the datafile arrived using the processing parameters from config file.
        returns: creation time (ct) and dict of amplitudes {"Tx1":amp1, ...} 
                 or None, None in case of errors
        '''
        ct          = None
        amp_data    = {}
        print(f"[Debug] process_and_move {filepath}")
        if  not filepath.endswith(self.datafmt) and not filepath.startswith(self.key):
            #print("Nones",filepath, "filepath ends", filepath.endswith(self.datafmt) , "key:", filepath.startswith(self.key))
            #sys.exit(0)
            #logging.debug(f"[DEBUG] {filepath} key or format incorrect")
            print(f"[DEBUG] {filepath} key or format incorrect")
            return ct, amp_data
            
        if filepath in self.latest_processed:
            #logging.debug(f"[DEBUG] {filepath} in latest_processed")
            print(f"[DEBUG] {filepath} in latest_processed")
            return ct, amp_data
        
        time0 = time.perf_counter()

        try:
            #ct, amp_data = process_file.process_channels(filepath) # improved version
            ct, amp_data = self.processf(filepath)
            time1 = time.perf_counter()
            # print(ct)
            # print(amp_data)
            print(f"[DEBUG] Result: ct={ct}, amp_data={amp_data}")
            #logging.debug(f"[DEBUG] Result: ct={ct}, amp_data={amp_data}")

        except Exception as e:
            #print(f"Error processing {filepath}: {e}")
            #sys.exit(0)
            raise(f"Error processing {filepath}: {e}")
            processing_ok = False
        
        if amp_data==None or amp_data=={}:
            processing_ok = False
            # as observed, can occurr that file has been already moved... why ? TODO
            #if os.path.isfile(filepath):
            shutil.move(filepath, os.path.join(self.failed_dir, os.path.basename(filepath)))
            #print(f"[!] Failed {filepath} : moved to {self.failed_dir}")
            #logging.debug(f"[Debug] Failed. process_and_move {filepath}: moved to {self.failed_dir}")
            print(f"[Debug] Failed. process_and_move {filepath}: moved to {self.failed_dir}")
            #self.move_by_date(filepath,  ct, self.failed_dir)
            sys.exit(0)
            return ct,amp_data
        # so far this should be ok... but there's always a worst case.. idk by the time
        # let's suppose it will run ok

        processing_ok = True
        if self.nfiles_pending is not np.inf : self.backlogprogress()
        # shutil.move(filepath, os.path.join(self.processed_dir, os.path.basename(filepath)))
        self.move_by_date(filepath, ct, self.processed_dir)
        self.latest_processed.append(filepath)
        # send to DB
        self.db_client.send_to_db(ct, amp_data)

        return ct, amp_data

    def backlogprogress(self):
        if self.counter%100==0: # print every 10
            # print(f"Processing {os.path.basename(filepath)}", end="::")
            # for k, v in amp_data.items():
            #     print(f"{k}={v:.4f}", end="\t")
            # print(f"_dt={time1-time0:.4f}")
            print(f" [Backlog] Processing  {self.counter / self.nfiles_pending * 100 :3.2f} %", end="\r", flush=True)
        self.counter += 1

    def on_moved(self, event):
        if not event.is_directory:
            self.process_and_move(event.dest_path)
        

    def on_created(self, event):
        if not event.is_directory:
            self.process_and_move(event.src_path)

    def on_closed(self, event):
        if not event.is_directory and os.path.exists(event.src_path):
            self.process_and_move(event.src_path)
    
    def move_by_date(self, file, ct, dest_dir):
        year = ct.strftime("%Y")
        month = ct.strftime("%m")
        day = ct.strftime("%d")
        dest_file = os.path.join(dest_dir, year, month, day, os.path.basename(file))
        
        # Crear solo los directorios padres (no el archivo)
        os.makedirs(os.path.dirname(dest_file), exist_ok=True)
        
        shutil.move(file, dest_file)
        #print(f"Moved {file} to {dest_file}")

    def process_from_sftp():
        pass


def process_backlog_worker(filepath):
    """
    Worker independente for processing pendant files
    """    
    if not os.path.exists(filepath):
        return None, None
    return worker_handler.process_and_move(filepath)
    # return worker_handler.process_and_move(f)

def init_worker_process(arrival_dir, key, localdbname, processed_dir, failed_dir, datafmt, loc, nfiles_pending):
    """
    Se ejecuta UNA SOLA VEZ por cada core cuando arranca.
    Crea la instancia y la deja lista para ser reusada.
    """
    global worker_handler
    worker_handler = FileHandler(
        arrival_dir=arrival_dir, 
        key=key, 
        localdbname=localdbname, 
        processed_dir=processed_dir, 
        failed_dir=failed_dir, 
        datafmt=datafmt, 
        loc=loc,
        nfiles_pending=nfiles_pending
    )  


if __name__ == "__main__":
    #multiprocessing.set_start_method('spawn', force=True)
    parser = argparse.ArgumentParser(
        description="Watcher for data files. Monitors a directory and processes files with a given key.",
        epilog="Example: python watcher.py /arrival/path PLO -m -n --processed-dir /success --failed-dir /failed --datafmt '.bin' --loc 'PIU'"
    )
    parser.add_argument(
        "directory_to_watch",
        help="Path to the directory to monitor for new files."
    )
    parser.add_argument(
        "--key",
        help="File key to filter (e.g., PLO, PIU, TEST)."
    )
    parser.add_argument(
        "-m", "--mode",
        choices=["-n", "-c", "-cp"],
        default="-n",
        help="Operation mode: -n for node (station), -c for centralized server (move and organize), -cp for centralized processor. Default: -n."
    )
    parser.add_argument(
        "--processed-dir",
        dest="processed_path",
        default=None,
        help="Directory where successfully processed files will be moved."
    )
    parser.add_argument(
        "--failed-dir",
        dest="failed_path",
        default=None,
        help="Directory where failed files will be moved."
    )
    parser.add_argument(
        "--datafmt",
        dest="datafmt",
        choices=[".bin", ".tar.gz"],
        default=".bin",
        help="Format of data files: .bin or .tar.gz"
    )
    parser.add_argument(
        "--loc",
        dest="loc",
        choices=["PLO", "PIU", "SBY"],
        default="",
        help="Small name of the receiver's location: PIU, PLO or SBY/AQP"
    )

    args            = parser.parse_args()
    path_to_watch   = args.directory_to_watch
    key             = args.key
    mode            = args.mode
    failed_dir      = args.failed_path
    processed_dir   = args.processed_path
    datafmt         = args.datafmt
    loc             = args.loc

    # Validar que ambos directorios se proporcionen juntos o ninguno 
    if (args.processed_path is None):
        parser.error(" --processed-dir must be provided")

    # Convertir a Path si existen, de lo contrario None
    processed_path = Path(args.processed_path) if args.processed_path else None
    failed_path    = Path(args.failed_path) if args.failed_path else None
    localdbname    = f"localdb_{key}.db" if not processed_path else f"{str(processed_path)}/amplitude_{key}.db"
    # instance to process remainded data
    '''
    worker_handler = FileHandler(
                                arrival_dir=arrival_dir, 
                                key=key, 
                                localdbname=localdbname, 
                                processed_dir=processed_dir, 
                                failed_dir=failed_dir, 
                                datafmt=datafmt, 
                                loc=loc
    )'''
    
    event_handler = FileHandler(path_to_watch, key, 
                                localdbname=localdbname, 
                                processed_dir=processed_dir, 
                                failed_dir=None, 
                                datafmt=datafmt
                                )
    #print(f"\nprocessed_dir = {event_handler.proc}")
    observer = Observer()
    observer.schedule(event_handler, path_to_watch, recursive=False)
    # Before the observer starts, lets grab the existing files in the arrival directory
    files = [os.path.join(r, _f) for r, d, f in os.walk(path_to_watch) for _f in f if (key in _f and _f.endswith(datafmt))]
    print(files[1])
    # start the observer, it runs as a thread (kinda paralel with the pending processing)
    observer.start()

    #---------------------
    # process the existing
    # --------------------
    if files:
        print("\n[Backlog Worker] Found", len(files), "files")
        with ProcessPoolExecutor( 
                                max_workers=1,
                                initializer=init_worker_process,
                                initargs=(path_to_watch, key, localdbname, processed_dir, failed_dir, datafmt, args.loc, len(files))
                                ) as executor:
            #worker_handler.nfiles_pending = len(files)
            futures = {executor.submit(process_backlog_worker, f): f for f in files}
            processed = 0
            for future in as_completed(futures):
                filepath = futures[future]
                print(filepath)
                try:
                #if 1:
                    ct, amp_data = future.result()
                    print(ct, amp_data)
                    processed += 1
                except Exception as e:
                    print(f"\n[Backlog Worker] Error  al procesar {filepath}: {e}")
        
        print(f"\n[Backlog Worker] all done ({processed}/{len(files)})")



    print(f"\n[Watchdog Receiver] -> {path_to_watch}...")
    # just run til keyboard interrupt
    # this keeps observer running alongside this main
    try:
        while True:
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("KeyboardInterrupt: Stopping watcher")
        observer.stop()
    observer.join()


