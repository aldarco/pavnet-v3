# Processing code for the V3 
# this code is called by the receiver code
# after the extraction of the amplitudes these vales are sent to the DB

import time
time0 = time.perf_counter() # HOW MUCH TIME DOES THIS WHOLE CODE TAKES?
import sys
import os
import numpy as np
import matplotlib.pyplot as plt
import pandas as pd
import datetime
import json
try:
    from . import utils
    from . import fft_pavnet
    from .import baseband_processor as baseband
except ImportError as e:
    import utils
    import fft_pavnet
    import baseband_processor as baseband

with open(f'{os.path.dirname(__file__)}/config_params.json', 'r') as f:
    config = json.load(f)
    #print(json.dumps(config, indent=4))

dspconfig   = config["DSP"]
npts        = dspconfig["fft_npts"]
nptsv2      = dspconfig["npts-v2"]
Fs          = dspconfig["sampling_frequency"]
deltaf      = dspconfig["delta_f"]
Txs         = dspconfig["vlf_transmitters"]
backup_path = None #"/data/pavnet/datafiles/"
ramdisk     = "/run/user/1000/temprpdata/"
SLEEPT      = 2 #seconds
farr        = np.arange(npts)*Fs / npts
rxname      = "SI_" # config["vlf_transmitters"]["PLO"]
txs_index   = {}

# IF demod
bb = baseband.baseband(Fs, deltaf, npts, targets=Txs)

for txname in Txs.keys():
    f_ = Txs[txname]
    idx_inf = np.argmin(abs(farr-(f_ - deltaf)))
    idx_sup = np.argmin(abs(farr-(f_ + deltaf)))
    txs_index[txname] = (idx_inf, idx_sup)

class processorv2:
    '''
    processor for the v2 data files from pavnet
    this data has Fs=50ksps and 16k pts
    '''
    def __init__(self, Fs=50_000, npts=int(2**14)):
        self.npts      = npts
        self.Fs        = Fs
        self.txs_index = {}
        self.farr      = np.arange(self.npts)*self.Fs / self.npts
        deltaf         = 100
        for txname in Txs.keys():
            f_ = Txs[txname]
            idx_inf = np.argmin(abs(self.farr-(f_ - deltaf)))
            idx_sup = np.argmin(abs(self.farr-(f_ + deltaf)))
            self.txs_index[txname] = (idx_inf, idx_sup)
    
    def _process_iq(self, xi, xq, fft_npts=int(2**14), sampling_freq=50_000):
        xt = xi + 1j*xq
        # print(lenx)
        X = fft_pavnet.fft_overlap(xt, fft_npts=fft_npts, sampling_freq=Fs)
        amps = amp_at_fx_localmax(X, self.farr, self.txs_index)
        return amps

    def processv2(self, FILEPATH):
        #amp_data = {name:0 for name in Txs.keys()}#pd.DataFrame()
        
        xi, xq, ct = utils.read_datafilev2(FILEPATH) 
        #creationtime = os.path.getctime(FILEPATH) # creationtime based on system 
        #creationtime = os.path.getmtime(FILEPATH) # modificationtime based on system
        # ct = datetime.datetime.fromtimestamp(creationtime) 
        amps = self._process_iq(xi, xq,fft_npts=self.npts, sampling_freq=self.Fs)
        return ct, amps

    def process(self, filepath):
        return self.processv2(filepath, )





def amp_at_fx_integral(X, X_f, tx_index):
    amps = {}
    for name in tx_index.keys():
        inf, sup = tx_index[name]
        wX = X[inf : sup+1]
        wf = X_f[inf : sup+1]
        df = wf[1]-wf[0]
        amps[name] = sum(wX * df)/(sum(np.diff(wf)))
    return amps

def amp_at_fx_localmax(X, X_f, tx_index):
    amps = {}
    for name in tx_index.keys():
        inf, sup = tx_index[name]
        # print(len(X),inf, sup)
        wX = X[inf : sup+1]
        # wf = X_f[inf : sup+1]
        # df = wf[1]-wf[0]
        amps[name] = max(wX)
    return amps

def _process_iq(xi, xq, fft_npts=int(2**14), sampling_freq=50_000, txs_index=txs_index):
    xt = xi + 1j*xq
    # print(lenx)
    X = fft_pavnet.fft_overlap(xt, fft_npts=fft_npts, sampling_freq=Fs)
    amps = amp_at_fx_localmax(X, farr, txs_index)
    return amps



def process(FILEPATH):
    # process v3 / BIN FILES
    xi, xq, lenx, ct = utils.read_datafile(FILEPATH) 

    #creationtime = os.path.getctime(FILEPATH) # creationtime based on system 
    #creationtime = os.path.getmtime(FILEPATH) # modificationtime based on system
    # ct = datetime.datetime.fromtimestamp(creationtime) 
    amps = _process_iq(xi, xq)    
    return ct, amps

def process_channels(FILEPATH):
    # v3 datafiles, using RF oscillator to baseband
    xi, xq, lenx, ct = utils.read_datafile(FILEPATH) 
    if xi is None: return None, None
    amps = {}
    for name in Txs.keys():
        ftx = Txs[name]
        _amp = bb.ftx_to_baseband(xi,xq, ftx)
        amps[name] = _amp

    return ct, amps

def process_channels_v2(FILEPATH):
    # v3 datafiles, using RF oscillator to baseband
    # Fs fixed to 50e3
    xi, xq, ct = utils.read_datafilev2(FILEPATH) 
    #bb.npts = npts
    amps = {}
    # for name in Txs.keys():
    #     ftx = Txs[name]
    #     _amp = bb.ftx_to_baseband(xi,xq, f_target=ftx)
    #     amps[name] = _amp
    amps = bb.multi_ftx_to_baseband(xi,xq)
    
    return ct, amps

def processv2(FILEPATH, fft_npts, Fs, ):
    #amp_data = {name:0 for name in Txs.keys()}#pd.DataFrame()
    
    xi, xq, ct = utils.read_datafilev2(FILEPATH) 
    #creationtime = os.path.getctime(FILEPATH) # creationtime based on system 
    #creationtime = os.path.getmtime(FILEPATH) # modificationtime based on system
    # ct = datetime.datetime.fromtimestamp(creationtime) 
    amps = _process_iq(xi, xq,fft_npts=fft_npts, sampling_freq=Fs )
    return ct, amps

if __name__ == "__main__":
    try: 
        FILEPATH = sys.argv[1]
        #ct, amp_data = process(FILEPATH)
        pv2 = processorv2(Fs=50_000, npts=int(2**12))
        ct, amp_data = pv2.process(FILEPATH)
        time1 = time.perf_counter()
        print(ct)#, end=" :: ")
        #print(amp_data)
        for k in amp_data.keys():
            #print(k)
            print(f"{k}= {amp_data[k]:.4f}", end="\t")
        
        print(f"_dt={time1-time0:.4f}")
        
        # texec.append(time1-time0)
        # let the system know it worked correctly
        sys.exit(0)
    
    except Exception as e:
        # some error occurred and the file must be moved to
        print(f"Error {e}")
        sys.exit(1)
    
    
    
            
