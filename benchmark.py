#!/usr/bin/env python3
"""QuantFeed benchmark - runs multiple load tests"""
import subprocess
import time
import socket
import threading
import json

def run_test(name, clients, symbols, duration, tick_ms):
    print(f"\n=== {name} ===")
    server = subprocess.Popen(
        ['build/Release/qfeed_server.exe', str(9000 + clients), f'--tick={tick_ms}'],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
    time.sleep(1.5)

    all_syms = ['AAPL','MSFT','NVDA','GOOG','TSLA','AMZN','META','NFLX','AMD','INTC',
                'CRM','ORCL','CSCO','ADBE','PYPL','UBER','LYFT','SNAP','TWTR','SQ']
    syms = all_syms[:symbols]

    received = {'count': 0}
    lock = threading.Lock()
    stop = threading.Event()

    def client():
        try:
            s = socket.create_connection(('127.0.0.1', 9000 + clients), timeout=5)
            s.sendall(b'CONNECT\n')
            time.sleep(0.1)
            for sym in syms:
                s.sendall(('SUBSCRIBE ' + sym + '\n').encode())
                time.sleep(0.005)
            buf = ''
            start = time.time()
            while not stop.is_set() and time.time() - start < duration + 1:
                try:
                    s.settimeout(1.0)
                    data = s.recv(4096)
                    if not data: break
                    buf += data.decode()
                    lines = buf.split('\n')
                    buf = lines[-1]
                    for line in lines[:-1]:
                        if line.startswith('UPDATE'):
                            with lock:
                                received['count'] += 1
                except socket.timeout:
                    continue
                except:
                    break
            s.close()
        except Exception:
            pass

    threads = []
    for i in range(clients):
        t = threading.Thread(target=client)
        t.start()
        threads.append(t)
        time.sleep(0.01)

    time.sleep(duration)
    stop.set()
    for t in threads:
        t.join(timeout=3)

    server.terminate()
    try: server.communicate(timeout=3)
    except: pass

    # Calculate expected
    # Each tick generates updates for ALL symbols simultaneously
    ticks_per_sec = 1000 / tick_ms
    expected_per_client = ticks_per_sec * duration * symbols
    expected_total = expected_per_client * clients
    actual = received['count']
    rate = actual / expected_total * 100 if expected_total > 0 else 0

    print(f"  Expected: {expected_total:.0f} ({expected_per_client:.0f}/client)")
    print(f"  Actual:   {actual} ({actual/duration:.0f}/sec)")
    print(f"  Rate: {rate:.1f}%")

    return {
        'name': name, 'clients': clients, 'symbols': symbols,
        'duration': duration, 'tick_ms': tick_ms,
        'expected': expected_total, 'actual': actual, 'rate': rate
    }

print("QUANTFEED BENCHMARK")
print("="*50)

results = []

# Baseline: 10 clients, 5 symbols, 5s, 100ms tick
results.append(run_test('Baseline (10c, 5s, 5s, 100ms)', 10, 5, 5, 100))

# Scale clients
results.append(run_test('Scale Clients (50c, 5s, 5s, 100ms)', 50, 5, 5, 100))

# Scale symbols
results.append(run_test('Scale Symbols (10c, 15s, 5s, 100ms)', 10, 15, 5, 100))

# High frequency
results.append(run_test('High Freq (10c, 5s, 5s, 50ms)', 10, 5, 5, 50))

# Stress: longer
results.append(run_test('Stress (50c, 15s, 5s, 100ms)', 50, 5, 15, 100))

print("\nSUMMARY")
print("="*70)
print(f"{'Test':<40} {'Clients':>7} {'Symbols':>7} {'Exp':>8} {'Act':>8} {'Rate':>8}")
print('-'*70)
for r in results:
    print(f'{r["name"]:<40} {r["clients"]:>7} {r["symbols"]:>7} {r["expected"]:>8.0f} {r["actual"]:>8} {r["rate"]:>7.1f}%')

with open('benchmark_results.json', 'w') as f:
    json.dump(results, f, indent=2)
print('\nSaved to benchmark_results.json')