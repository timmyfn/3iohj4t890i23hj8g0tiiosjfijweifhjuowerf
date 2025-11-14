from flask import Flask, render_template, request, send_from_directory, Response, stream_with_context, jsonify
import os
import requests
from urllib.parse import urlparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from queue import Queue
import re
import random
import time
import socks
import socket

app = Flask(__name__)

RESULTS_DIR = "results"
PROXY_SOURCES_DIR = "proxy_sources"
os.makedirs(RESULTS_DIR, exist_ok=True)
os.makedirs(PROXY_SOURCES_DIR, exist_ok=True)

# Configuration
THREADS = 150
TIMEOUT = 5
MIN_DELAY = 0.02
MAX_DELAY = 0.10

def load_proxy_sources():
    """Load proxy sources from text files"""
    sources = []
    
    # Load HTTP/HTTPS sources
    http_file = os.path.join(PROXY_SOURCES_DIR, "http.txt")
    if os.path.exists(http_file):
        with open(http_file, 'r', encoding='utf-8') as f:
            sources.extend([line.strip() for line in f if line.strip() and not line.startswith('#')])
    
    # Load SOCKS4 sources
    socks4_file = os.path.join(PROXY_SOURCES_DIR, "socks4.txt")
    if os.path.exists(socks4_file):
        with open(socks4_file, 'r', encoding='utf-8') as f:
            sources.extend([line.strip() for line in f if line.strip() and not line.startswith('#')])
    
    # Load SOCKS5 sources
    socks5_file = os.path.join(PROXY_SOURCES_DIR, "socks5.txt")
    if os.path.exists(socks5_file):
        with open(socks5_file, 'r', encoding='utf-8') as f:
            sources.extend([line.strip() for line in f if line.strip() and not line.startswith('#')])
    
    print(f"Loaded {len(sources)} proxy sources from files")
    return sources

# Load proxy sources at startup
PROXY_SOURCES = load_proxy_sources()

class ProxyGatherer:
    def __init__(self):
        self.session = requests.Session()
        self.session.headers.update({
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
        })
    
    def clean_proxy(self, proxy_line):
        """Enhanced proxy cleaning for all protocols"""
        if not proxy_line:
            return None
            
        line = proxy_line.strip()
        if not line:
            return None
            
        # Store protocol info
        protocol = 'http'  # default
        
        # Detect and remove protocol prefixes
        if line.startswith('socks4://'):
            protocol = 'socks4'
            line = line[9:]
        elif line.startswith('socks5://'):
            protocol = 'socks5' 
            line = line[9:]
        elif line.startswith('http://'):
            protocol = 'http'
            line = line[7:]
        elif line.startswith('https://'):
            protocol = 'https'
            line = line[8:]
            
        # Remove trailing slashes and paths
        line = line.rstrip('/').split('/')[0]
        
        # Extract IP:PORT
        ip_port_pattern = r'(\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}:\d{1,5})'
        match = re.search(ip_port_pattern, line)
        if match:
            return f"{protocol}://{match.group(1)}"
            
        return None
    
    def fetch_proxies_from_source(self, url):
        """Fetch proxies from a single source"""
        try:
            print(f"Fetching from: {url}")
            response = self.session.get(url, timeout=15)
            if response.status_code == 200:
                proxies = set()
                for line in response.text.splitlines():
                    cleaned = self.clean_proxy(line)
                    if cleaned:
                        proxies.add(cleaned)
                print(f"✓ Fetched {len(proxies)} proxies from {url}")
                return list(proxies)
            else:
                print(f"✗ Failed to fetch from {url} - Status: {response.status_code}")
        except Exception as e:
            print(f"✗ Error fetching from {url}: {str(e)}")
        return []
    
    def gather_all_proxies(self):
        """Gather proxies from all sources and remove duplicates"""
        all_proxies = set()
        
        print("Starting proxy gathering from online sources...")
        print(f"Total sources: {len(PROXY_SOURCES)}")
        
        successful_sources = 0
        total_proxies_collected = 0
        
        with ThreadPoolExecutor(max_workers=15) as executor:
            future_to_url = {executor.submit(self.fetch_proxies_from_source, url): url for url in PROXY_SOURCES}
            
            for future in as_completed(future_to_url):
                url = future_to_url[future]
                try:
                    proxies = future.result()
                    if proxies:
                        successful_sources += 1
                        total_proxies_collected += len(proxies)
                        all_proxies.update(proxies)
                except Exception as e:
                    print(f"✗ Error processing {url}: {e}")
        
        unique_proxies = list(all_proxies)
        
        # Count by protocol
        protocol_count = {'http': 0, 'https': 0, 'socks4': 0, 'socks5': 0}
        for proxy in unique_proxies:
            for protocol in protocol_count:
                if proxy.startswith(protocol):
                    protocol_count[protocol] += 1
                    break
        
        print(f"\n=== GATHERING SUMMARY ===")
        print(f"Successful sources: {successful_sources}/{len(PROXY_SOURCES)}")
        print(f"Total proxies collected: {total_proxies_collected}")
        print(f"Unique proxies after deduplication: {len(unique_proxies)}")
        print(f"By protocol: {protocol_count}")
        print(f"========================\n")
        
        return unique_proxies

# Initialize proxy gatherer
proxy_gatherer = ProxyGatherer()

def get_proxy_type(proxy_url):
    """Extract proxy type from URL"""
    if proxy_url.startswith('socks4://'):
        return 'socks4'
    elif proxy_url.startswith('socks5://'):
        return 'socks5'
    elif proxy_url.startswith('https://'):
        return 'https'
    else:
        return 'http'

def test_proxy_with_protocol(proxy_url, target_url):
    """
    Test proxy with proper protocol support (HTTP, HTTPS, SOCKS4, SOCKS5)
    """
    # Add randomized delay
    time.sleep(random.uniform(MIN_DELAY, MAX_DELAY))
    
    try:
        # Parse proxy URL to get protocol and address
        if proxy_url.startswith('socks4://'):
            proxy_type = socks.SOCKS4
            proxy_addr = proxy_url[9:]
        elif proxy_url.startswith('socks5://'):
            proxy_type = socks.SOCKS5  
            proxy_addr = proxy_url[9:]
        elif proxy_url.startswith('https://'):
            proxy_type = 'https'
            proxy_addr = proxy_url[8:]
        else:  # http:// or default
            proxy_type = 'http'
            proxy_addr = proxy_url[7:] if proxy_url.startswith('http://') else proxy_url
        
        # Split IP:PORT
        if ':' in proxy_addr:
            ip, port = proxy_addr.split(':', 1)
            port = int(port)
        else:
            return False
            
        # Prepare proxies dict for requests
        if proxy_type in ['http', 'https']:
            proxies = {
                'http': f'{proxy_type}://{ip}:{port}',
                'https': f'{proxy_type}://{ip}:{port}'
            }
            headers = {
                'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
            }
            
            response = requests.get(
                target_url,
                proxies=proxies,
                timeout=TIMEOUT,
                headers=headers,
                allow_redirects=True
            )
            return response.status_code == 200
            
        else:  # SOCKS proxy
            # Create a SOCKS socket
            socks.set_default_proxy(proxy_type, ip, port)
            socket.socket = socks.socksocket
            
            # Test the connection
            response = requests.get(
                target_url,
                timeout=TIMEOUT,
                headers={'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'},
                allow_redirects=True
            )
            
            # Reset socket to default
            socks.set_default_proxy()
            socket.socket = socket._socketobject
            
            return response.status_code == 200
            
    except Exception as e:
        # Reset socket on error
        try:
            socks.set_default_proxy()
            socket.socket = socket._socketobject
        except:
            pass
        return False

@app.route("/gather_proxies", methods=["POST"])
def gather_proxies():
    """Gather proxies from online sources"""
    try:
        proxies = proxy_gatherer.gather_all_proxies()
        return jsonify({
            "success": True,
            "proxies": proxies,
            "count": len(proxies)
        })
    except Exception as e:
        return jsonify({
            "success": False,
            "error": str(e)
        }), 500

def clean_proxy_line(line: str):
    """
    Convert a raw proxy line into protocol://ip:port format
    """
    if not line:
        return None
    s = line.strip()
    if not s:
        return None

    # Take the first token if multiple
    s = s.split()[0]

    # Default to http if no protocol specified
    if not any(s.startswith(proto) for proto in ['http://', 'https://', 'socks4://', 'socks5://']):
        s = 'http://' + s

    return s

def slugify(name: str) -> str:
    cleaned = "".join(c.lower() if c.isalnum() else "_" for c in name)
    return cleaned.strip("_") or "service"

def process_proxy(proxy_url, selected_services, service_names):
    """
    Test proxy against all selected services
    """
    worked_for = set()
    
    for svc, name in zip(selected_services, service_names):
        if test_proxy_with_protocol(proxy_url, svc["url"]):
            worked_for.add(name)

    return {
        "proxy": proxy_url,
        "worked_for": worked_for,
        "proxy_type": get_proxy_type(proxy_url)
    }

@app.route("/")
def index():
    return render_template("index.html")

@app.route("/check_stream", methods=["POST"])
def check_stream():
    data = request.get_json(force=True)
    proxies_raw = data.get("proxies", "")
    services = data.get("services", [])

    # Clean + dedupe proxies
    seen = set()
    proxy_list = []
    for line in proxies_raw.splitlines():
        proxy_url = clean_proxy_line(line)
        if not proxy_url:
            continue
        if proxy_url in seen:
            continue
        seen.add(proxy_url)
        proxy_list.append(proxy_url)

    if not proxy_list:
        return jsonify({"error": "No valid proxies provided."}), 400

    selected_services = [s for s in services if s.get("selected") and s.get("url")]
    if not selected_services:
        return jsonify({"error": "No services selected."}), 400

    service_names = []
    for svc in selected_services:
        name = (svc.get("name") or "").strip()
        if not name:
            name = urlparse(svc["url"]).netloc
        service_names.append(name)

    total = len(proxy_list)
    service_name_set = set(service_names)

    # Track working proxies by service AND proxy type
    working_any = set()
    working_on_all = []
    
    # New structure: service -> proxy_type -> list of proxies
    per_service_per_type = {}
    for name in service_names:
        per_service_per_type[name] = {
            'http': [], 'https': [], 'socks4': [], 'socks5': []
        }
    
    # Track working proxies by proxy type (for workingall files)
    working_by_type = {
        'http': set(), 'https': set(), 'socks4': set(), 'socks5': set()
    }
    working_all_by_type = {
        'http': [], 'https': [], 'socks4': [], 'socks5': []
    }

    sse_queue = Queue()
    checked = 0

    def send_update(proxy, worked_for, proxy_type):
        nonlocal checked
        checked += 1

        if worked_for:
            working_any.add(proxy)
            working_by_type[proxy_type].add(proxy)
            
            for service_name in worked_for:
                per_service_per_type[service_name][proxy_type].append(proxy)
                
            if worked_for == service_name_set:
                working_on_all.append(proxy)
                working_all_by_type[proxy_type].append(proxy)

        working = len(working_any)
        bad = checked - working
        sse_queue.put(f"UPDATE {checked} {working} {bad}\n")

    def run_threaded_checks():
        with ThreadPoolExecutor(max_workers=THREADS) as executor:
            futures = {
                executor.submit(process_proxy, p, selected_services, service_names): p
                for p in proxy_list
            }

            for future in as_completed(futures):
                result = future.result()
                send_update(result["proxy"], result["worked_for"], result["proxy_type"])

        sse_queue.put("FINISHED\n")

    import threading
    threading.Thread(target=run_threaded_checks, daemon=True).start()

    def generate():
        yield f"TOTAL {total}\n"

        finished = False
        while not finished:
            line = sse_queue.get()
            if line == "FINISHED\n":
                finished = True
            else:
                yield line

        files = []

        def extract_ip_port(proxy_url):
            """Extract just ip:port from protocol://ip:port format"""
            if proxy_url.startswith('http://'):
                return proxy_url[7:]
            elif proxy_url.startswith('https://'):
                return proxy_url[8:]
            elif proxy_url.startswith('socks4://'):
                return proxy_url[9:]
            elif proxy_url.startswith('socks5://'):
                return proxy_url[9:]
            return proxy_url

        # Create workingonall files by proxy type (ip:port format)
        for proxy_type in ['http', 'https', 'socks4', 'socks5']:
            if working_all_by_type[proxy_type]:
                filename = f"workingall_{proxy_type}.txt"
                filepath = os.path.join(RESULTS_DIR, filename)
                # Extract just ip:port from each proxy for saving
                ip_port_proxies = [extract_ip_port(proxy) for proxy in working_all_by_type[proxy_type]]
                with open(filepath, "w", encoding="utf-8") as f:
                    f.write("\n".join(ip_port_proxies))
                files.append(filename)

        # Create service files by proxy type (ip:port format)
        for service_name, type_dict in per_service_per_type.items():
            for proxy_type, proxies in type_dict.items():
                if proxies:
                    filename = f"{slugify(service_name)}_{proxy_type}.txt"
                    filepath = os.path.join(RESULTS_DIR, filename)
                    
                    # Remove duplicates and extract just ip:port for saving
                    seen_proxies = set()
                    unique_proxies = []
                    for proxy in proxies:
                        ip_port = extract_ip_port(proxy)
                        if ip_port not in seen_proxies:
                            seen_proxies.add(ip_port)
                            unique_proxies.append(ip_port)
                    
                    with open(filepath, "w", encoding="utf-8") as f:
                        f.write("\n".join(unique_proxies))
                    files.append(filename)

        # Create overall working proxies file (all types combined, ip:port format)
        if working_any:
            all_working_file = os.path.join(RESULTS_DIR, "working_all_proxies.txt")
            # Extract just ip:port from all working proxies for saving
            ip_port_proxies = [extract_ip_port(proxy) for proxy in working_any]
            with open(all_working_file, "w", encoding="utf-8") as f:
                f.write("\n".join(ip_port_proxies))
            files.append("working_all_proxies.txt")

        yield "FILES " + ",".join(files) + "\n"
        yield "DONE\n"

    return Response(stream_with_context(generate()), mimetype="text/plain")

@app.route("/download/<path:filename>")
def download(filename):
    return send_from_directory(RESULTS_DIR, filename, as_attachment=True)

if __name__ == "__main__":
    app.run(debug=True)