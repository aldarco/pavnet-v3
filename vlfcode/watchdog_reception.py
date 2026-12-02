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
import argparse
import datetime
from watchdog.events import FileSystemEventHandler
from watchdog.observers import Observer
from collections import deque
from pathlib import Path
# print(Path(__file__).parent)
sys.path.append(str(Path(__file__).parent))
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
    def __init__(self, arrival_dir, key, localdbname="localdbname.db", processed_dir=None, failed_dir=None, datafmt=".bin", loc=None):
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
        self.nfiles_pending = np.inf

    def process_and_move(self, filepath):
        '''
        Process the datafile arrived using the processing parameters from config file.
        returns: creation time (ct) and dict of amplitudes {"Tx1":amp1, ...} 
                 or None, None in case of errors
        '''
        ct          = None
        amp_data    = {}
        if  not filepath.endswith(self.datafmt) and not filepath.startswith(self.key):
            return ct, amp_data
        if filepath in self.latest_processed:
            return ct, amp_data
        
        time0 = time.perf_counter()

        try:
        #if True:
            #ct, amp_data = process_file.process_channels(filepath) # improved version
            ct, amp_data = self.processf(filepath)
            time1 = time.perf_counter()
            # print(ct)
            # print(amp_data)

        except Exception as e:
            print(f"Error processing {filepath}: {e}")
            processing_ok = False
        
        if amp_data==None or amp_data=={}:
            processing_ok = False
            # as observed, can occurr that file has been already moved... why ? TODO
            #if os.path.isfile(filepath):
            print(f"ct none... trying to move")
            shutil.move(filepath, os.path.join(self.failed_dir, os.path.basename(filepath)))
            #self.move_by_date(filepath,  ct, self.failed_dir)
            return None, None
        # so far this should be ok... but there's always a worst case.. idk by the time
        # let's suppose it will run ok
        if self.counter%100==0: # print every 10
            # print(f"Processing {os.path.basename(filepath)}", end="::")
            for k, v in amp_data.items():
                print(f"{k}={v:.4f}", end="\t")
            # print(f"_dt={time1-time0:.4f}")
            print(f" Processing Pending {self.counter / self.nfiles_pending * 100 :3.2f} %", end="\r")
        self.counter += 1
        processing_ok = True
  
        # shutil.move(filepath, os.path.join(self.processed_dir, os.path.basename(filepath)))
        self.move_by_date(filepath, ct, self.processed_dir)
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

	#def process_onefile(self, ):

if __name__ == "__main__":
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
    parser.add_argument(
        "--watchdog",
        #dest="single",
		action=argparse.BooleanOptionalAction,
        #choices=[True, False],
        default=True,
        help="To process single file using the pipeline. It's nos a watchdog actually, just a single file processor."
     )
    args            = parser.parse_args()
    path_to_watch   = args.directory_to_watch
    key             = args.key
    mode            = args.mode
    failed_dir      = args.failed_path
    processed_dir   = args.processed_path
    datafmt         = args.datafmt
    loc             = args.loc
    graball	        = args.watchdog

    # Validar que ambos directorios se proporcionen juntos o ninguno 
    if (args.processed_path is None):
        parser.error(" --processed-dir must be provided")

    # Convertir a Path si existen, de lo contrario None
    processed_path = Path(args.processed_path) if args.processed_path else None
    failed_path = Path(args.failed_path) if args.failed_path else None

  
    localdbname = f"localdb_{key}.db" if not processed_path else f"{str(processed_path)}/amplitude_{key}.db"
    event_handler = FileHandler(path_to_watch, key, 
                                localdbname=localdbname, 
                                processed_dir=processed_dir, 
                                failed_dir=None, 
                                datafmt=datafmt
                                )
    #print(f"\nprocessed_dir = {event_handler.proc}")
    observer = Observer()
    observer.schedule(event_handler, path_to_watch, recursive=False)

    
    if graball : #mode == "-n":

        # Before the observer starts, lets grab the existing files in the arrival directory
        files = [os.path.join(r, _f) for r,d, f in os.walk(path_to_watch) for _f in f if (key in _f and _f.endswith(datafmt))]
        event_handler.nfiles_pending = len(files)
        print(f"found {event_handler.nfiles_pending} pending")
        # start the observer, it runs as a thread (kinda paralel with the pending processing)
        observer.start()
        # process the existing, so we can avoid the race condition
        for f in files:
            c,a = event_handler.process_and_move(f )
            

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

    # mode to process a single file
    elif graball==False: 
        f = path_to_watch # in this mode, path to watch is not a path actually but a file path
        event_handler.process_and_move(f)

    else:
        raise("Unknown operation mode.")
