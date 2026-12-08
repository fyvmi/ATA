import multiprocessing as mp

def worker(name, ready, start): #her processi kontrol eden, teknik direktor varimsi fonksiyonumuz, name yani producer mi consumer mi, hazir mi, ve hazir atesi verildi mi seyi veren, fatih terim kisaca
    ready.put(name)
    start.wait()
    print(f"{name} baslatildi")

if __name__ == "__main__":
    ctx = mp.get_context("spawn")
    ready = ctx.Queue()
    start = ctx.Event()
    procs = [ctx.Process(target=worker, args=(n, ready, start))
         for n in ("producer", "consumer")]
    for p in procs:
        p.start()
    for _ in procs:
        print("hazır" , ready.get(timeout=10))
    start.set()
    for p in procs:
        p.join()
        