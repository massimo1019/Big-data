import socket
import time
import random
import threading

# Target address and port
HOST = '10.128.0.16'
PORT = 9999

random.seed(42)


def generate_fixed_usernames():
    total_users = 20000
    high_freq_count = 15000
    
    usernames = []
    for i in range(total_users):
        base = i * 123456789
        username = f"user_{(base % 1000000):06d}"
        usernames.append(username)
    
    random.shuffle(usernames)
    high_freq_users = usernames[:high_freq_count]
    normal_users = usernames[high_freq_count:]
    
    return high_freq_users, normal_users

print("Generating fixed usernames...")
high_freq_users, normal_users = generate_fixed_usernames()

print(f"High-frequency users: {len(high_freq_users)} (15,000 fixed)")
print(f"Normal users: {len(normal_users)} (5,000 fixed)")


stats = {
    'total_sent': 0,
    'user_counts': {},
    'start_time': None
}


for user in high_freq_users + normal_users:
    stats['user_counts'][user] = 0


def send_fixed_usernames(thread_id, duration=30):
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(10)
        sock.connect((HOST, PORT))
        
        thread_sent = 0
        local_start = time.time()
        
        while time.time() - local_start < duration:
            if random.random() < 0.85:
                user = random.choice(high_freq_users)
            else:
                user = random.choice(normal_users)
            
            sock.send((user + "\n").encode())
            
            stats['user_counts'][user] += 1
            stats['total_sent'] += 1
            thread_sent += 1
            
            # 控制发送速率
            if thread_sent % 1000 == 0:
                time.sleep(0.001)
        
        sock.close()
        return thread_sent
        
    except Exception as e:
        print(f"Thread {thread_id} error: {e}")
        return 0

def monitor_progress():
    stats['start_time'] = time.time()
    
    last_update = time.time()
    
    while True:
        elapsed = time.time() - stats['start_time']
        if elapsed > 30:
            break
        
        if time.time() - last_update >= 2:
            users_over_10 = sum(1 for count in stats['user_counts'].values() if count >= 10)
            
            hf_users_over_10 = 0
            for user in high_freq_users:
                if stats['user_counts'][user] >= 10:
                    hf_users_over_10 += 1
            
            progress = min(100, (elapsed / 30) * 100)
            
            print(f"\r[Progress] {progress:.1f}% | Time: {elapsed:.1f}s | "
                  f"Total: {stats['total_sent']:,} | "
                  f"All users 10+: {users_over_10:,} | "
                  f"HF users 10+: {hf_users_over_10:,}/15,000", 
                  end="", flush=True)
            
            last_update = time.time()
        
        time.sleep(0.1)
    
    print()

def main():
    print("=" * 80)
    print("FIXED USERNAMES ATTACK TEST")
    print("20,000 fixed usernames (15,000 high-frequency)")
    print(f"Target: {HOST}:{PORT}")
    print("=" * 80)
    
    monitor_thread = threading.Thread(target=monitor_progress)
    monitor_thread.daemon = True
    monitor_thread.start()
    
    threads = []
    thread_count = 10
    
    for i in range(thread_count):
        t = threading.Thread(target=send_fixed_usernames, args=(i+1, 30))
        t.start()
        threads.append(t)
        time.sleep(0.05)
    
    for t in threads:
        t.join()
    
    print("\n" + "=" * 80)
    print("FINAL STATISTICS")
    print("=" * 80)
    
    hf_counts = [stats['user_counts'][user] for user in high_freq_users]
    hf_over_10 = sum(1 for count in hf_counts if count >= 10)
    hf_over_20 = sum(1 for count in hf_counts if count >= 20)
    hf_avg = sum(hf_counts) / len(hf_counts)
    
    print(f"Total usernames sent: {stats['total_sent']:,}")
    print(f"High-frequency users (15,000 fixed):")
    print(f"  - Users with 10+ hits: {hf_over_10:,} ({hf_over_10/15000*100:.1f}%)")
    print(f"  - Users with 20+ hits: {hf_over_20:,} ({hf_over_20/15000*100:.1f}%)")
    print(f"  - Average hits per user: {hf_avg:.2f}")
    print(f"  - Max hits: {max(hf_counts)}")
    print(f"  - Min hits: {min(hf_counts)}")
    
    print("\nSample usernames and counts:")
    print("High-frequency users:")
    for user in list(high_freq_users)[:3]:
        print(f"  {user}: {stats['user_counts'][user]} hits")
    
    print("\nNormal users:")
    for user in list(normal_users)[:3]:
        print(f"  {user}: {stats['user_counts'][user]} hits")
    
    print("\nChecking if blacklisted users are included...")
    blacklist_users = ["tom", "jerry", "bob", "chufeng", "evil_user"]
    for bl_user in blacklist_users:
        if bl_user in stats['user_counts']:
            print(f"  {bl_user}: {stats['user_counts'][bl_user]} hits")
        else:
            print(f"  {bl_user}: Not in attack list (add to script if needed)")

if __name__ == "__main__":
    main()