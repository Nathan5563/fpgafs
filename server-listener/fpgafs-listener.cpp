// SPDX-License-Identifier: GPL
// Author: Anton Melnychuk & Nathan Abebe
//
// fpgafs_daemon.cpp (TCP file transfer version): Userspace daemon for FPGA control system
//
#include <liburing.h>
#include <sys/socket.h>
#include <linux/netlink.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <unistd.h>
#include <signal.h>
#include <string.h>
#include <condition_variable>
#include <errno.h>
#include <thread>
#include <vector>
#include <queue>
#include <mutex>
#include <shared_mutex>
#include <unordered_map>
#include <string>
#include <iostream>
#include <atomic>
#include <iomanip>
#include <algorithm>
#include <sys/types.h>
#include <netdb.h>
#include <unistd.h>


#define NETLINK_USER 31
#define BUF_SIZE 8192  // Increased from 256 to handle larger output data
#define UDP_PORT 12345 // UDP port for UDP commands
#define TCP_PORT 12346  // TCP port for file transfers
#define THREAD_POOL_SIZE 4
#define TCP_PACKET_SIZE 8192
#define MAX_FILE_SIZE (100 * 1024 * 1024) // 100MB max file size

struct DeviceInfo {
    std::string ip;
};

struct RebootJob {
    std::string dna;
    std::string ip;
};

struct ConfigureJob {
    std::string dna;
    std::string ip;
};

struct ImageJob {
    std::string dna;
    std::string ip;
    std::string image_path;
};

struct ExecutableJob {
    std::string dna;
    std::string ip;
    std::string executable_path;
};

struct InputJob {
    std::string dna;
    std::string ip;
    std::string input_path;
};

struct RunJob {
    std::string dna;
    std::string ip;
};

struct OutputJob {
    std::string dna;
    std::string ip;
};

std::unordered_map<std::string, DeviceInfo> device_map;
std::shared_mutex device_map_mutex;

// Map to store output data for each DNA
std::unordered_map<std::string, std::string> output_buffers;
std::mutex output_buffers_mutex;


std::queue<RebootJob> reboot_job_queue;
std::queue<ConfigureJob> configure_job_queue;
std::queue<ImageJob> image_job_queue;
std::queue<ExecutableJob> executable_job_queue;
std::queue<InputJob> input_job_queue;
std::queue<RunJob> run_job_queue;
std::queue<OutputJob> output_job_queue;
std::mutex job_queue_mutex;
std::mutex configure_job_queue_mutex;
std::mutex image_job_queue_mutex;
std::mutex executable_job_queue_mutex;
std::mutex input_job_queue_mutex;
std::mutex run_job_queue_mutex;
std::mutex output_job_queue_mutex;
std::condition_variable reboot_job_cv;
std::condition_variable configure_job_cv;
std::condition_variable image_job_cv;
std::condition_variable executable_job_cv;
std::condition_variable input_job_cv;
std::condition_variable run_job_cv;
std::condition_variable output_job_cv;
std::atomic<bool> running{true};

void handle_signal(int) {
    running = false;
    reboot_job_cv.notify_all();
    configure_job_cv.notify_all();
    image_job_cv.notify_all();
    executable_job_cv.notify_all();
    input_job_cv.notify_all();
    run_job_cv.notify_all();
    output_job_cv.notify_all();
}

void log_reboot_event_tcp(const std::string& dna, const std::string& ip) {
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) return;
    struct sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(12346);
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (connect(sock, (struct sockaddr*)&addr, sizeof(addr)) == 0) {
        std::string logmsg = "REBOOT " + dna + " " + ip + "\n";
        send(sock, logmsg.c_str(), logmsg.size(), 0);
    }
    close(sock);
}

void send_udp_reboot(const std::string& ip, const std::string& dna = "") {
    int udp_fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (udp_fd < 0) {
        std::cerr << "[udp] socket(udp) failed: " << strerror(errno) << std::endl;
        return;
    }

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(UDP_PORT);
    if (inet_pton(AF_INET, ip.c_str(), &addr.sin_addr) != 1) {
        std::cerr << "[udp] Invalid IP: " << ip << std::endl;
        close(udp_fd);
        return;
    }

    const char* payload = "REBOOT";
    ssize_t sent = sendto(udp_fd, payload, strlen(payload), 0,
                         (struct sockaddr*)&addr, sizeof(addr));

    if (sent < 0) {
        std::cerr << "[udp] sendto failed: " << strerror(errno) << std::endl;
    } else {
        std::cout << "[udp] Sent REBOOT to " << ip << ":" << UDP_PORT << " for DNA=" << dna << " (" << sent << " bytes)\n";
    }

    close(udp_fd);
    if (!dna.empty()) log_reboot_event_tcp(dna, ip);
}

void send_udp_configure(const std::string& ip, const std::string& dna = "") {
    int udp_fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (udp_fd < 0) {
        std::cerr << "[udp] socket(udp) failed: " << strerror(errno) << std::endl;
        return;
    }

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(UDP_PORT);
    if (inet_pton(AF_INET, ip.c_str(), &addr.sin_addr) != 1) {
        std::cerr << "[udp] Invalid IP: " << ip << std::endl;
        close(udp_fd);
        return;
    }

    const char* payload = "CONFIGURE";
    ssize_t sent = sendto(udp_fd, payload, strlen(payload), 0,
                         (struct sockaddr*)&addr, sizeof(addr));

    if (sent < 0) {
        std::cerr << "[udp] sendto failed: " << strerror(errno) << std::endl;
    } else {
        std::cout << "[udp] Sent CONFIGURE to " << ip << ":" << UDP_PORT << " for DNA=" << dna << " (" << sent << " bytes)\n";
    }

    close(udp_fd);
    if (!dna.empty()) log_reboot_event_tcp(dna, ip);
}

void send_udp_run(const std::string& ip, const std::string& dna = "") {
    int udp_fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (udp_fd < 0) {
        std::cerr << "[udp] socket(udp) failed: " << strerror(errno) << std::endl;
        return;
    }

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(UDP_PORT);
    if (inet_pton(AF_INET, ip.c_str(), &addr.sin_addr) != 1) {
        std::cerr << "[udp] Invalid IP: " << ip << std::endl;
        close(udp_fd);
        return;
    }

    const char* payload = "RUN";
    ssize_t sent = sendto(udp_fd, payload, strlen(payload), 0,
                         (struct sockaddr*)&addr, sizeof(addr));

    if (sent < 0) {
        std::cerr << "[udp] sendto failed: " << strerror(errno) << std::endl;
    } else {
        std::cout << "[udp] Sent RUN to " << ip << ":" << UDP_PORT << " for DNA=" << dna << " (" << sent << " bytes)\n";
    }

    close(udp_fd);
    if (!dna.empty()) log_reboot_event_tcp(dna, ip);
}

void send_udp_output_request(const std::string& ip, const std::string& dna = "") {
    int udp_fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (udp_fd < 0) {
        std::cerr << "[udp] socket(udp) failed: " << strerror(errno) << std::endl;
        return;
    }

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(UDP_PORT);
    if (inet_pton(AF_INET, ip.c_str(), &addr.sin_addr) != 1) {
        std::cerr << "[udp] Invalid IP: " << ip << std::endl;
        close(udp_fd);
        return;
    }

    const char* payload = "OUTPUT_REQUEST";
    ssize_t sent = sendto(udp_fd, payload, strlen(payload), 0,
                         (struct sockaddr*)&addr, sizeof(addr));

    if (sent < 0) {
        std::cerr << "[udp] sendto failed: " << strerror(errno) << std::endl;
    } else {
        std::cout << "[udp] Sent OUTPUT_REQUEST to " << ip << ":" << UDP_PORT << " for DNA=" << dna << " (" << sent << " bytes)\n";
    }

    close(udp_fd);
    if (!dna.empty()) log_reboot_event_tcp(dna, ip);
}

// Function to send a file over TCP in chunks
void send_file_over_tcp(const std::string& ip, const std::string& filename, const std::string& file_type, const std::string& dna = "") {
    int tcp_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (tcp_fd < 0) {
        std::cerr << "[tcp] socket(tcp) failed: " << strerror(errno) << std::endl;
        return;
    }

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(TCP_PORT);
    if (inet_pton(AF_INET, ip.c_str(), &addr.sin_addr) != 1) {
        std::cerr << "[tcp] Invalid IP: " << ip << std::endl;
        close(tcp_fd);
        return;
    }

    // Connect to the client
    if (connect(tcp_fd, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        std::cerr << "[tcp] Failed to connect to " << ip << ":" << TCP_PORT << " - " << strerror(errno) << std::endl;
        close(tcp_fd);
        return;
    }

    // Open the file
    FILE* file = fopen(filename.c_str(), "rb");
    if (!file) {
        std::cerr << "[tcp] Failed to open file: " << filename << " - " << strerror(errno) << std::endl;
        close(tcp_fd);
        return;
    }

    // Get file size
    fseek(file, 0, SEEK_END);
    long file_size = ftell(file);
    fseek(file, 0, SEEK_SET);

    if (file_size > MAX_FILE_SIZE) {
        std::cerr << "[tcp] File too large: " << filename << " (" << file_size << " bytes)\n";
        fclose(file);
        close(tcp_fd);
        return;
    }

    std::cout << "[tcp] Sending " << file_type << " file: " << filename << " (" << file_size << " bytes) to " << ip << ":" << TCP_PORT << std::endl;

    // Send file header
    std::string header = file_type + ":" + std::to_string(file_size) + "\n";
    ssize_t sent = send(tcp_fd, header.c_str(), header.length(), 0);
    if (sent < 0) {
        std::cerr << "[tcp] Failed to send header: " << strerror(errno) << std::endl;
        fclose(file);
        close(tcp_fd);
        return;
    }

    // Send file data in chunks
    char buffer[TCP_PACKET_SIZE];
    size_t total_sent = 0;
    size_t chunk_id = 0;

    while (!feof(file)) {
        size_t bytes_read = fread(buffer, 1, sizeof(buffer), file);
        if (bytes_read == 0) break;

        // Send chunk header: CHUNK:<chunk_id>:<size>\n
        std::string chunk_header = "CHUNK:" + std::to_string(chunk_id) + ":" + std::to_string(bytes_read) + "\n";
        sent = send(tcp_fd, chunk_header.c_str(), chunk_header.length(), 0);
        if (sent < 0) {
            std::cerr << "[tcp] Failed to send chunk header " << chunk_id << ": " << strerror(errno) << std::endl;
            break;
        }

        // Send chunk data
        sent = send(tcp_fd, buffer, bytes_read, 0);
        if (sent < 0) {
            std::cerr << "[tcp] Failed to send chunk " << chunk_id << " data: " << strerror(errno) << std::endl;
            break;
        }

        total_sent += bytes_read;
        chunk_id++;

        // Small delay to prevent overwhelming the network
        usleep(1000); // 1ms delay
    }

    // Send end marker
    std::string end_marker = file_type + ":END\n";
    send(tcp_fd, end_marker.c_str(), end_marker.length(), 0);

    fclose(file);
    close(tcp_fd);

    std::cout << "[tcp] Completed sending " << file_type << " file: " << filename 
              << " (" << total_sent << "/" << file_size << " bytes) to " << ip << ":" << TCP_PORT << std::endl;
}

// Function to send all image files to FPGA
void send_image_files(const std::string& ip, const std::string& image_path, const std::string& dna = "") {
    std::cout << "[tcp] Starting image transfer to " << ip << " from path: " << image_path << std::endl;

    // List of files to send
    std::vector<std::pair<std::string, std::string>> files = {
        {image_path + "/BOOT.BIN", "BOOT"},
        {image_path + "/Image", "IMAGE"},
        {image_path + "/system.dtb", "DTB"},
        {image_path + "/rootfs.tar.gz", "ROOTFS"}
    };

    for (const auto& file_pair : files) {
        const std::string& filepath = file_pair.first;
        const std::string& file_type = file_pair.second;

        // Check if file exists
        if (access(filepath.c_str(), F_OK) != 0) {
            std::cerr << "[tcp] Warning: File not found: " << filepath << std::endl;
            continue;
        }

        send_file_over_tcp(ip, filepath, file_type, dna);
        
        // Small delay between files
        usleep(100000); // 100ms delay
    }

    std::cout << "[tcp] Completed image transfer to " << ip << std::endl;
}

// Function to send executable file to FPGA
void send_executable_file(const std::string& ip, const std::string& executable_path, const std::string& dna = "") {
    std::cout << "[tcp] Sending executable file to " << ip << " from path: " << executable_path << std::endl;
    
    // Check if file exists
    if (access(executable_path.c_str(), F_OK) != 0) {
        std::cerr << "[tcp] Error: Executable file not found: " << executable_path << std::endl;
        return;
    }

    // Send executable file with type "EXEC"
    send_file_over_tcp(ip, executable_path, "EXEC", dna);
}

// Function to send input file to FPGA
void send_input_file(const std::string& ip, const std::string& input_path, const std::string& dna = "") {
    std::cout << "[tcp] Sending input file to " << ip << " from path: " << input_path << std::endl;
    
    // Check if file exists
    if (access(input_path.c_str(), F_OK) != 0) {
        std::cerr << "[tcp] Error: Input file not found: " << input_path << std::endl;
        return;
    }

    // Send input file with type "INPUT"
    send_file_over_tcp(ip, input_path, "INPUT", dna);
}

void reboot_worker() {
    while (running) {
        std::unique_lock<std::mutex> lock(job_queue_mutex);
        reboot_job_cv.wait(lock, []{ return !reboot_job_queue.empty() || !running; });
        if (!running && reboot_job_queue.empty()) break;
        RebootJob job = reboot_job_queue.front();
        reboot_job_queue.pop();
        lock.unlock();
        send_udp_reboot(job.ip, job.dna);
    }
}

void configure_worker() {
    while (running) {
        std::unique_lock<std::mutex> lock(configure_job_queue_mutex);
        configure_job_cv.wait(lock, []{ return !configure_job_queue.empty() || !running; });
        if (!running && configure_job_queue.empty()) break;
        ConfigureJob job = configure_job_queue.front();
        configure_job_queue.pop();
        lock.unlock();
        send_udp_configure(job.ip, job.dna);
    }
}

void image_worker() {
    while (running) {
        std::unique_lock<std::mutex> lock(image_job_queue_mutex);
        image_job_cv.wait(lock, []{ return !image_job_queue.empty() || !running; });
        if (!running && image_job_queue.empty()) break;
        ImageJob job = image_job_queue.front();
        image_job_queue.pop();
        lock.unlock();
        send_image_files(job.ip, job.image_path, job.dna);
    }
}

void executable_worker() {
    while (running) {
        std::unique_lock<std::mutex> lock(executable_job_queue_mutex);
        executable_job_cv.wait(lock, []{ return !executable_job_queue.empty() || !running; });
        if (!running && executable_job_queue.empty()) break;
        ExecutableJob job = executable_job_queue.front();
        executable_job_queue.pop();
        lock.unlock();
        send_executable_file(job.ip, job.executable_path, job.dna);
    }
}

void input_worker() {
    while (running) {
        std::unique_lock<std::mutex> lock(input_job_queue_mutex);
        input_job_cv.wait(lock, []{ return !input_job_queue.empty() || !running; });
        if (!running && input_job_queue.empty()) break;
        InputJob job = input_job_queue.front();
        input_job_queue.pop();
        lock.unlock();
        send_input_file(job.ip, job.input_path, job.dna);
    }
}

void run_worker() {
    while (running) {
        std::unique_lock<std::mutex> lock(run_job_queue_mutex);
        run_job_cv.wait(lock, []{ return !run_job_queue.empty() || !running; });
        if (!running && run_job_queue.empty()) break;
        RunJob job = run_job_queue.front();
        run_job_queue.pop();
        lock.unlock();
        send_udp_run(job.ip, job.dna);
    }
}

void output_worker() {
    while (running) {
        std::unique_lock<std::mutex> lock(output_job_queue_mutex);
        output_job_cv.wait(lock, []{ return !output_job_queue.empty() || !running; });
        if (!running && output_job_queue.empty()) break;
        OutputJob job = output_job_queue.front();
        output_job_queue.pop();
        lock.unlock();
        send_udp_output_request(job.ip, job.dna);
    }
}

void send_netlink_registration(int nl_fd, const std::string& dna, const std::string& ip) {
    char payload[BUF_SIZE];
    snprintf(payload, sizeof(payload), "%s,%s", dna.c_str(), ip.c_str());
    struct nlmsghdr *nlh = (struct nlmsghdr*)malloc(NLMSG_SPACE(strlen(payload)+1));
    memset(nlh, 0, NLMSG_SPACE(strlen(payload)+1));
    nlh->nlmsg_len   = NLMSG_SPACE(strlen(payload)+1);
    nlh->nlmsg_pid   = getpid();
    nlh->nlmsg_flags = 0;
    strcpy((char*)NLMSG_DATA(nlh), payload);
    struct sockaddr_nl dest_addr{};
    dest_addr.nl_family = AF_NETLINK;
    dest_addr.nl_pid = 0;
    dest_addr.nl_groups = 0;
    struct iovec iov = { .iov_base = (void*)nlh, .iov_len = nlh->nlmsg_len };
    struct msghdr msg = {
        .msg_name = (void*)&dest_addr,
        .msg_namelen = sizeof(dest_addr),
        .msg_iov = &iov,
        .msg_iovlen = 1,
    };
    if (sendmsg(nl_fd, &msg, 0) < 0) {
        perror("sendmsg(netlink)");
    }
    free(nlh);
}

void send_netlink_output_data(int nl_fd, const std::string& dna, const std::string& output_data) {
    // Split large output data into chunks if necessary
    const size_t max_chunk_size = BUF_SIZE - 100; // Leave room for header
    size_t offset = 0;
    
    while (offset < output_data.length()) {
        size_t chunk_size = std::min(max_chunk_size, output_data.length() - offset);
        std::string chunk = output_data.substr(offset, chunk_size);
        
        char payload[BUF_SIZE];
        snprintf(payload, sizeof(payload), "OUTPUT_DATA:%s,%s", dna.c_str(), chunk.c_str());
        
        struct nlmsghdr *nlh = (struct nlmsghdr*)malloc(NLMSG_SPACE(strlen(payload)+1));
        if (!nlh) {
            std::cerr << "[netlink] Failed to allocate memory for output data\n";
            return;
        }
        
        memset(nlh, 0, NLMSG_SPACE(strlen(payload)+1));
        nlh->nlmsg_len   = NLMSG_SPACE(strlen(payload)+1);
        nlh->nlmsg_pid   = getpid();
        nlh->nlmsg_flags = 0;
        strcpy((char*)NLMSG_DATA(nlh), payload);
        
        struct sockaddr_nl dest_addr{};
        dest_addr.nl_family = AF_NETLINK;
        dest_addr.nl_pid = 0;
        dest_addr.nl_groups = 0;
        
        struct iovec iov = { .iov_base = (void*)nlh, .iov_len = nlh->nlmsg_len };
        struct msghdr msg = {
            .msg_name = (void*)&dest_addr,
            .msg_namelen = sizeof(dest_addr),
            .msg_iov = &iov,
            .msg_iovlen = 1,
        };
        
        if (sendmsg(nl_fd, &msg, 0) < 0) {
            std::cerr << "[netlink] Failed to send output data chunk: " << strerror(errno) << std::endl;
        } else {
            std::cout << "[netlink] Sent output data chunk (" << chunk_size << " bytes)\n";
        }
        
        free(nlh);
        offset += chunk_size;
        
        // Small delay between chunks to avoid overwhelming the kernel
        usleep(1000); // 1ms delay
    }
}

void udp_server_thread(int nl_fd) {
    int udp_fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (udp_fd < 0) {
        perror("socket(udp)");
        return;
    }
    struct sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(UDP_PORT);
    if (bind(udp_fd, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        perror("bind(udp)");
        close(udp_fd);
        return;
    }
    std::cout << "[udp] Listening for FPGA registrations on port " << UDP_PORT << "...\n";

    char buf[BUF_SIZE];
    while (running) {
        struct sockaddr_in src{};
        socklen_t src_len = sizeof(src);
        ssize_t n = recvfrom(udp_fd, buf, sizeof(buf)-1, 0, (struct sockaddr*)&src, &src_len);
        if (n <= 0) continue;
        buf[n] = '\0';
        std::string msg(buf);
        std::cout << "[udp] Received: " << msg << std::endl;
        char ip_str[INET_ADDRSTRLEN];
        inet_ntop(AF_INET, &src.sin_addr, ip_str, sizeof(ip_str));
        std::string ip(ip_str);
        
        if (msg.substr(0, 7) == "OUTPUT:") {
            // Parse OUTPUT:dna,ip,stdout_data
            size_t p1 = msg.find(',', 7);
            if (p1 != std::string::npos) {
                std::string dna = msg.substr(7, p1-7);
                size_t p2 = msg.find(',', p1+1);
                if (p2 != std::string::npos) {
                    std::string received_ip = msg.substr(p1+1, p2-p1-1);
                    std::string output_data = msg.substr(p2+1);
                    
                    if (received_ip != ip) {
                        std::cerr << "[udp] Warning: IP mismatch in OUTPUT from payload vs source: " << received_ip << " != " << ip << std::endl;
                    }
                    
                    std::cout << "[udp] Received OUTPUT from DNA=" << dna 
                              << " IP=" << ip << " data=" << output_data << std::endl;
                    
                    // Store output data for the kernel to read
                    {
                        std::lock_guard<std::mutex> lock(output_buffers_mutex);
                        output_buffers[dna] += output_data;
                    }
                }
            }
        } else if (msg.length() >= 16 && msg.substr(0, 16) == "OUTPUT_COMPLETE:") {
            // std::cout << "[udp] Debug - OUTPUT_COMPLETE condition met!" << std::endl;
            // Parse OUTPUT_COMPLETE:dna,ip,total_bytes
            size_t p1 = msg.find(',', 16);
            if (p1 != std::string::npos) {
                std::string dna = msg.substr(16, p1-16);
                size_t p2 = msg.find(',', p1+1);
                if (p2 != std::string::npos) {
                    std::string received_ip = msg.substr(p1+1, p2-p1-1);
                    std::string total_bytes_str = msg.substr(p2+1);
                    
                    if (received_ip != ip) {
                        std::cerr << "[udp] Warning: IP mismatch in OUTPUT_COMPLETE from payload vs source: " << received_ip << " != " << ip << std::endl;
                    }
                    
                    std::cout << "[udp] OUTPUT_COMPLETE from DNA=" << dna 
                              << " IP=" << ip << " total_bytes=" << total_bytes_str << std::endl;
                    
                    // Send complete output data back to kernel
                    {
                        std::lock_guard<std::mutex> lock(output_buffers_mutex);
                        auto it = output_buffers.find(dna);
                        if (it != output_buffers.end()) {
                            std::cout << "[udp] Sending output data to kernel: " << it->second << std::endl;
                            send_netlink_output_data(nl_fd, dna, it->second);
                            output_buffers.erase(it);
                        } else {
                            std::cout << "[udp] No output data found for DNA=" << dna << ", sending empty response\n";
                            send_netlink_output_data(nl_fd, dna, "");
                        }
                    }
                }
            }
        } else if (msg.find(',') != std::string::npos && msg.find("OUTPUT") == std::string::npos) {
            // Handle regular registration messages (DNA,IP format) - exclude OUTPUT messages
            size_t comma = msg.find(',');
            std::string dna = msg.substr(0, comma);
            std::string received_ip = msg.substr(comma + 1);
            if (received_ip != ip) {
                std::cerr << "[udp] Warning: IP mismatch from payload vs source: " << received_ip << " != " << ip << std::endl;
            }
            send_netlink_registration(nl_fd, dna, ip);
            std::cout << "[udp] Registered FPGA: DNA=" << dna << " IP=" << ip << std::endl;
        } else {
            std::cerr << "[udp] Unknown message format: " << msg << std::endl;
        }
    }
    close(udp_fd);
}

void netlink_loop(io_uring* ring, int nl_fd) {
    char buf[BUF_SIZE];
    while (running) {
        io_uring_sqe* sqe = io_uring_get_sqe(ring);
        if (!sqe) break;
        struct iovec iov{};
        iov.iov_base = buf;
        iov.iov_len = sizeof(buf);
        struct msghdr msg{};
        msg.msg_iov = &iov;
        msg.msg_iovlen = 1;
        io_uring_prep_recvmsg(sqe, nl_fd, &msg, 0);
        sqe->user_data = 1;
        if (io_uring_submit_and_wait(ring, 1) < 0) break;
        io_uring_cqe* cqe;
        if (io_uring_wait_cqe(ring, &cqe) < 0) break;
        if (cqe->res > 0) {
            struct nlmsghdr* nlh = (struct nlmsghdr*)buf;
            char* payload = (char*)NLMSG_DATA(nlh);
            std::string msg(payload);
            if (msg.substr(0, 7) == "reboot,") {
                size_t p1 = msg.find(',', 7);
                if (p1 != std::string::npos) {
                    std::string dna = msg.substr(7, p1-7);
                    std::string ip = msg.substr(p1+1);
                    {
                        std::lock_guard<std::mutex> lock(job_queue_mutex);
                        reboot_job_queue.push({dna, ip});
                    }
                    reboot_job_cv.notify_one();
                }
            } else if (msg.substr(0, 10) == "configure,") {
                size_t p1 = msg.find(',', 10);
                if (p1 != std::string::npos) {
                    std::string dna = msg.substr(10, p1-10);
                    std::string ip = msg.substr(p1+1);
                    {
                        std::lock_guard<std::mutex> lock(configure_job_queue_mutex);
                        configure_job_queue.push({dna, ip});
                    }
                    configure_job_cv.notify_one();
                }
            } else if (msg.substr(0, 6) == "image,") {
                size_t p1 = msg.find(',', 6);
                if (p1 != std::string::npos) {
                    std::string dna = msg.substr(6, p1-6);
                    size_t p2 = msg.find(',', p1+1);
                    if (p2 != std::string::npos) {
                        std::string ip = msg.substr(p1+1, p2-p1-1);
                        std::string image_path = msg.substr(p2+1);
                        
                        // Remove trailing newline if present
                        if (!image_path.empty() && image_path.back() == '\n') {
                            image_path.pop_back();
                        }
                        
                        {
                            std::lock_guard<std::mutex> lock(image_job_queue_mutex);
                            image_job_queue.push({dna, ip, image_path});
                        }
                        image_job_cv.notify_one();
                    }
                }
            } else if (msg.substr(0, 11) == "executable,") {
                size_t p1 = msg.find(',', 11);
                if (p1 != std::string::npos) {
                    std::string dna = msg.substr(11, p1-11);
                    size_t p2 = msg.find(',', p1+1);
                    if (p2 != std::string::npos) {
                        std::string ip = msg.substr(p1+1, p2-p1-1);
                        std::string executable_path = msg.substr(p2+1);

                        // Remove trailing newline if present
                        if (!executable_path.empty() && executable_path.back() == '\n') {
                            executable_path.pop_back();
                        }

                        {
                            std::lock_guard<std::mutex> lock(executable_job_queue_mutex);
                            executable_job_queue.push({dna, ip, executable_path});
                        }
                        executable_job_cv.notify_one();
                    }
                }
            } else if (msg.substr(0, 6) == "input,") {
                size_t p1 = msg.find(',', 6);
                if (p1 != std::string::npos) {
                    std::string dna = msg.substr(6, p1-6);
                    size_t p2 = msg.find(',', p1+1);
                    if (p2 != std::string::npos) {
                        std::string ip = msg.substr(p1+1, p2-p1-1);
                        std::string input_path = msg.substr(p2+1);
                        
                        // Remove trailing newline if present
                        if (!input_path.empty() && input_path.back() == '\n') {
                            input_path.pop_back();
                        }
                        
                        {
                            std::lock_guard<std::mutex> lock(input_job_queue_mutex);
                            input_job_queue.push({dna, ip, input_path});
                        }
                        input_job_cv.notify_one();
                    }
                }
            } else if (msg.substr(0, 4) == "run,") {
                size_t p1 = msg.find(',', 4);
                if (p1 != std::string::npos) {
                    std::string dna = msg.substr(4, p1-4);
                    std::string ip = msg.substr(p1+1);
                    {
                        std::lock_guard<std::mutex> lock(run_job_queue_mutex);
                        run_job_queue.push({dna, ip});
                    }
                    run_job_cv.notify_one();
                }
            } else if (msg.substr(0, 7) == "output,") {
                size_t p1 = msg.find(',', 7);
                if (p1 != std::string::npos) {
                    std::string dna = msg.substr(7, p1-7);
                    std::string ip = msg.substr(p1+1);
                    {
                        std::lock_guard<std::mutex> lock(output_job_queue_mutex);
                        output_job_queue.push({dna, ip});
                    }
                    output_job_cv.notify_one();
                }
            } else {
                size_t comma = msg.find(',');
                if (comma != std::string::npos) {
                    std::string dna = msg.substr(0, comma);
                    std::string ip = msg.substr(comma+1);
                    std::unique_lock lock(device_map_mutex);
                    device_map[dna] = DeviceInfo{ip};
                }
            }
        }
        io_uring_cqe_seen(ring, cqe);
    }
}

int main() {
    struct sigaction sa{};
    sa.sa_handler = handle_signal;
    sigaction(SIGINT, &sa, nullptr);
    sigaction(SIGTERM, &sa, nullptr);

    int nl_fd = socket(AF_NETLINK, SOCK_RAW, NETLINK_USER);
    if (nl_fd < 0) return 1;
    sockaddr_nl src_addr{};
    src_addr.nl_family = AF_NETLINK;
    src_addr.nl_pid = getpid();
    if (bind(nl_fd, (struct sockaddr*)&src_addr, sizeof(src_addr)) < 0) {
        close(nl_fd);
        return 1;
    }

    io_uring ring;
    if (io_uring_queue_init(32, &ring, 0) < 0) {
        close(nl_fd);
        return 1;
    }

    std::vector<std::thread> workers;
    for (int i = 0; i < THREAD_POOL_SIZE; ++i)
        workers.emplace_back(reboot_worker);

    std::vector<std::thread> configure_workers;
    for (int i = 0; i < THREAD_POOL_SIZE; ++i)
        configure_workers.emplace_back(configure_worker);

    std::vector<std::thread> image_workers;
    for (int i = 0; i < THREAD_POOL_SIZE; ++i)
        image_workers.emplace_back(image_worker);

    std::vector<std::thread> executable_workers;
    for (int i = 0; i < THREAD_POOL_SIZE; ++i)
        executable_workers.emplace_back(executable_worker);

    std::vector<std::thread> input_workers;
    for (int i = 0; i < THREAD_POOL_SIZE; ++i)
        input_workers.emplace_back(input_worker);

    std::vector<std::thread> run_workers;
    for (int i = 0; i < THREAD_POOL_SIZE; ++i)
        run_workers.emplace_back(run_worker);

    std::vector<std::thread> output_workers;
    for (int i = 0; i < THREAD_POOL_SIZE; ++i)
        output_workers.emplace_back(output_worker);

    std::thread udp_thread(udp_server_thread, nl_fd);
    netlink_loop(&ring, nl_fd);

    running = false;
    reboot_job_cv.notify_all();
    configure_job_cv.notify_all();
    image_job_cv.notify_all();
    executable_job_cv.notify_all();
    input_job_cv.notify_all();
    run_job_cv.notify_all();
    output_job_cv.notify_all();
    for (auto& t : workers) t.join();
    for (auto& t : configure_workers) t.join();
    for (auto& t : image_workers) t.join();
    for (auto& t : executable_workers) t.join();
    for (auto& t : input_workers) t.join();
    for (auto& t : run_workers) t.join();
    for (auto& t : output_workers) t.join();
    udp_thread.join();
    io_uring_queue_exit(&ring);
    close(nl_fd);
    return 0;
}
