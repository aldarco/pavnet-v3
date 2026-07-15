# Processing code for the V3 using a watchdog
# this code is called by the receiver code
# after the extraction of the amplitudes these vales are sent to the DB

import sys
import os
import time
import shutil
import numpy as np
import matplotlib.pyplot as plt
import pandas as pd
import json
import datetime
from watchdog.events import FileSystemEventHandler
from watchdog.observers import Observer
from collections import deque
#sys.path.append("/home/aldo/dataprocessing2/dataprocessingv2/code/")
from . import utils
from . import process_file
from .sendtodb import DBClient
import logging

# logs
logging.basicConfig(
    filename='logs/watchdog_reception.log',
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
    def __init__(self, arrival_dir, key, localdbname="localdbname.db"):
        # arrival_dir: path where datafiles arrive from RP
        # subfolders processed and failed are created inside this path
        self.arrival_dir = arrival_dir
        self.key = key
        self.failed_dir = os.path.join(arrival_dir, "failed")
        self.processed_dir = os.path.join(arrival_dir, "processed")
        self.db_client = DBClient(key, localdbname) # integrates remote and local (for unloaded data)

        os.makedirs(self.failed_dir, exist_ok=True)
        os.makedirs(self.processed_dir, exist_ok=True)
        self.latest_processed = deque([],5)

    def process_and_move(self, filepath):
        '''
        Process the datafile arrived using the processing parameters from config file.
        returns: creation time (ct) and dict of amplitudes {"Tx1":amp1, ...} 
                 or None, None in case of errors
        '''
        ct = None
        amp_data = {}
        if  not filepath.endswith('.bin') and not filepath.startswith(self.key):
            return ct, amp_data
        if filepath in self.latest_processed:
            return ct, amp_data
        print(f"Processing {os.path.basename(filepath)}")
        time0 = time.perf_counter()

        try:
            #ct, amp_data = process_file.process(filepath) # v3 format: .bin
            ct, amp_data = process_file.process_channels(filepath) # improved version
            time1 = time.perf_counter()
            # print(ct)
            # print(amp_data)

        except Exception as e:
            print(f"Error processing {filepath}: {e}")
            processing_ok = False
        
        if amp_data==None or amp_data=={}:
            processing_ok = False
            # as observed, can occurr that file has been already moved... why ? TODO
            if os.path.isfile(filepath):
                shutil.move(filepath, os.path.join(self.failed_dir, os.path.basename(filepath)))
            return None, None
        # so far this should be ok... but there's always a worst case.. idk by the time
        # let's suppose it will run ok
        for k, v in amp_data.items():
            print(f"{k}={v:.4f}", end="\t")
        print(f"_dt={time1-time0:.4f}")
        processing_ok = True
  
        shutil.move(filepath, os.path.join(self.processed_dir, os.path.basename(filepath)))
        
        self.latest_processed.append(filepath)
        # send to DB
        self.db_client.send_to_db(ct, amp_data)

        return ct, amp_data

    def on_moved(self, event):
        if not event.is_directory:
            self.process_and_move(event.dest_path)

    def on_created(self, event):
        if not event.is_directory:
            self.process_and_move(event.src_path)

    def on_closed(self, event):
        if not event.is_directory and os.path.exists(event.src_path):
            self.process_and_move(event.src_path)

# def organize


if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Usage: python watcher.py <directory_to_watch> <KEY> <MODE>")
        print("       - directory_to_watch: /arrival/path/")
        print("       - KEY: PLO, PIU, TEST, etc...")
        print("       - MODE: -n for node (station), -c for the centralized server (just move and organize datafiles), -cp centralized processor and organize. Default -n.") 
        sys.exit(1)

    path_to_watch = sys.argv[1]
    key           = sys.argv[2]
    mode = sys.argv[3] if len(sys.argv)>3 else "-n"
    localdbname = f"localdb_{key}.db"
    event_handler = FileHandler(path_to_watch, key, localdbname=localdbname)
    observer = Observer()
    observer.schedule(event_handler, path_to_watch, recursive=False)
    
    if mode == "-n":

        # Before the observer starts, lets grab the existing files in the arrival directory
        files = [os.path.join(path_to_watch, f) for f in os.listdir(path_to_watch) if (key in f and f.endswith(".bin"))]
        # start the observer, it runs as a thread (kinda paralel with the pending processing)
        observer.start()
        # process the existing, so we can avoid the race condition
        for f in files:
            event_handler.process_and_move(f )

        print(f"Watching {path_to_watch}...")
        # just run til keyboard interrupt
        # this keeps observer running alongside this main
        try:
            while True:
                time.sleep(0.5)
        except KeyboardInterrupt:
            print("KeyboardInterrupt: Stopping watcher")
            observer.stop()
        observer.join()
    
    elif mode == "-c":
        # TODO
    
    elif mode == "-cp":
        # pass
        event_handler.processed_dir = os.path.join(arrival_dir, "processed")
        for root, dirs, files in os.walk(path_to_watch):
            files = list(map(lambda x: os.path.join(root, x), files))
            sorted_files = sorted(files, key=lambda x: os.path.getctime(x))
            for _f in files:
                bname = os.basename(_f)

                try:
                    ct, amps = _process_channels(_file)
                    #print(ct, "::", amps)
                    amps["DateTime"] = ct
                    data.append(amps)
                    count += 1
                    count_sd += 1
                except Exception as e:
                    logging.error(f"Error processing file {_f}: {e}")
                    continue

    else:
        raise("Unknown operation mode.")
