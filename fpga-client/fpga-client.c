#include <linux/kernel.h>
#include <linux/init.h>
#include <linux/module.h>
#include <linux/slab.h>
#include <linux/io.h>
#include <linux/interrupt.h>
#include <linux/kthread.h>
#include <linux/delay.h>
#include <linux/net.h>
#include <linux/in.h>
#include <linux/socket.h>
#include <linux/netdevice.h>
#include <linux/inetdevice.h>
#include <net/sock.h>
#include <linux/reboot.h>
#include <linux/fs.h>
#include <linux/uaccess.h>
#include <linux/cred.h>
#include <linux/sched.h>
#include <linux/pid.h>
#include <linux/nsproxy.h>
#include <linux/ns_common.h>
#include <linux/utsname.h>
#include <linux/version.h>
#include <linux/kmod.h>

#include <linux/of_address.h>
#include <linux/of_device.h>
#include <linux/of_platform.h>
#include <linux/inet.h>

#define TARGET_IP "10.66.196.114"
#define TARGET_PORT 12345
#define TCP_PORT 12346  // TCP port for file transfers
#define IFACE_NAME "eth0"
#define DRIVER_NAME "fpga-client"

#define DNA_BASE_ADDR  0xF1250020
#define DNA_REG_SIZE   0x10  // 4 registers, each 4 bytes

// File transfer protocol constants
#define MAX_CHUNK_SIZE 8192
#define MAX_FILE_SIZE (100 * 1024 * 1024)  // 100MB max file size
#define MAX_CHUNKS (MAX_FILE_SIZE / MAX_CHUNK_SIZE)
#define IMAGE_DIR "/home/petalinux/image"
#define EXECUTABLE_DIR "/home/petalinux/executable"

// File types
typedef enum {
    FILE_TYPE_BOOT,
    FILE_TYPE_IMAGE,
    FILE_TYPE_DTB,
    FILE_TYPE_ROOTFS,
    FILE_TYPE_EXEC,
    FILE_TYPE_INPUT,
    FILE_TYPE_UNKNOWN
} file_type_t;

// File transfer state
typedef struct {
    file_type_t type;
    size_t expected_size;
    size_t received_size;
    struct file *fp;  // File handle for direct writing
    int chunk_count;
    int chunks_received[MAX_CHUNKS];
    char filename[64];
} file_transfer_t;

MODULE_LICENSE("GPL");
MODULE_AUTHOR("Anton Melnychuk & Nathan Abebe");
MODULE_DESCRIPTION("fpga-client kernel module with UDP heartbeats and TCP file transfer");

static void __iomem *dna_base = NULL;
static struct task_struct *heartbeat_thread = NULL;
static struct task_struct *udp_listener_thread = NULL;
static struct task_struct *tcp_listener_thread = NULL;
static struct socket *udp_send_sock = NULL;
static struct socket *udp_recv_sock = NULL;
static struct socket *tcp_listen_sock = NULL;
static int running = 1;

// File transfer state
static file_transfer_t current_transfer = {0};

// Forward declarations
int handle_file_transfer_packet(const char *packet, size_t packet_len);
static int execute_program(void);
static int send_output_data(void);

static int get_versal_dna_str(char *buf, size_t buflen) {
    u32 dna_words[4];
    if (!dna_base) {
        dna_base = ioremap(DNA_BASE_ADDR, DNA_REG_SIZE);
        if (!dna_base) {
            pr_err("%s: Failed to ioremap DNA registers\n", DRIVER_NAME);
            return -ENOMEM;
        }
    }
    dna_words[0] = ioread32(dna_base + 0x0);
    dna_words[1] = ioread32(dna_base + 0x4);
    dna_words[2] = ioread32(dna_base + 0x8);
    dna_words[3] = ioread32(dna_base + 0xC);

    return snprintf(buf, buflen, "%08x%08x%08x%08x",
        dna_words[3], dna_words[2], dna_words[1], dna_words[0]);
}

static int get_iface_ip(char *iface, char *ip_buf, size_t buf_len) {
    struct net_device *dev = dev_get_by_name(&init_net, iface);
    if (!dev)
        return -ENODEV;

    if (!dev->ip_ptr) {
        dev_put(dev);
        return -ENODATA;
    }

    struct in_device *in_dev = (struct in_device *)dev->ip_ptr;
    struct in_ifaddr *ifa = in_dev->ifa_list;
    if (!ifa) {
        dev_put(dev);
        return -ENODATA;
    }

    snprintf(ip_buf, buf_len, "%pI4", &ifa->ifa_address);
    dev_put(dev);
    return 0;
}

static void handle_server_command(const char *command, size_t command_len) {
    if (strncmp(command, "REBOOT", 6) == 0 && command_len >= 6) {
        pr_info("%s: Received REBOOT command, initiating reboot...\n", DRIVER_NAME);
        kernel_restart(NULL);
    } else if (strncmp(command, "CONFIGURE", 9) == 0 && command_len >= 9) {
        struct file *fp;
        const char *data = "1";
        loff_t pos = 0;
        ssize_t written;
        
        pr_info("%s: Received CONFIGURE command, writing to /proc/configure...\n", DRIVER_NAME);
        
        fp = filp_open("/proc/configure", O_WRONLY | O_CREAT, 0644);
        if (IS_ERR(fp)) {
            pr_err("%s: Failed to open /proc/configure: %ld\n", DRIVER_NAME, PTR_ERR(fp));
            return;
        }
        
        written = kernel_write(fp, data, strlen(data), &pos);
        if (written < 0) {
            pr_err("%s: Failed to write to /proc/configure: %ld\n", DRIVER_NAME, written);
        } else {
            pr_info("%s: Successfully wrote to /proc/configure\n", DRIVER_NAME);
        }
        
        filp_close(fp, NULL);
    } else if (strncmp(command, "RUN", 3) == 0 && command_len >= 3) {
        pr_info("%s: Received RUN command, executing program...\n", DRIVER_NAME);
        execute_program();
    } else if (strncmp(command, "OUTPUT_REQUEST", 13) == 0 && command_len >= 13) {
        pr_info("%s: Received OUTPUT_REQUEST command, sending output...\n", DRIVER_NAME);
        send_output_data();
    } else {
        // Try to handle as file transfer packet
        int ret = handle_file_transfer_packet(command, command_len);
        if (ret < 0) {
        pr_info("%s: Received unknown command: %s\n", DRIVER_NAME, command);
        }
    }
}

// File transfer helper functions
static file_type_t parse_file_type(const char *type_str) {
    if (strcmp(type_str, "BOOT") == 0) return FILE_TYPE_BOOT;
    if (strcmp(type_str, "IMAGE") == 0) return FILE_TYPE_IMAGE;
    if (strcmp(type_str, "DTB") == 0) return FILE_TYPE_DTB;
    if (strcmp(type_str, "ROOTFS") == 0) return FILE_TYPE_ROOTFS;
    if (strcmp(type_str, "EXEC") == 0) return FILE_TYPE_EXEC;
    if (strcmp(type_str, "INPUT") == 0) return FILE_TYPE_INPUT;
    return FILE_TYPE_UNKNOWN;
}

static const char* get_filename(file_type_t type) {
    switch (type) {
        case FILE_TYPE_BOOT: return "BOOT.BIN";
        case FILE_TYPE_IMAGE: return "Image";
        case FILE_TYPE_DTB: return "system.dtb";
        case FILE_TYPE_ROOTFS: return "rootfs.tar.gz";
        case FILE_TYPE_EXEC: return "exec";
        case FILE_TYPE_INPUT: return "input";
        default: return NULL;
    }
}

static int create_image_directory(void) {
    struct file *fp;
    char dir_path[128];
    char *argv[] = {NULL, NULL, NULL, NULL};
    char *envp[] = {NULL};
    int ret;
    
    // Check if directory already exists by trying to open a file in it
    snprintf(dir_path, sizeof(dir_path), "%s/.", IMAGE_DIR);
    fp = filp_open(dir_path, O_RDONLY, 0);
    if (!IS_ERR(fp)) {
        filp_close(fp, NULL);
        return 0; // Directory already exists
    }
    
    // Create directory using mkdir command
    argv[0] = "/bin/mkdir";
    argv[1] = "-p";
    argv[2] = IMAGE_DIR;
    
    pr_info("%s: Creating image directory: %s\n", DRIVER_NAME, IMAGE_DIR);
    
    ret = call_usermodehelper(argv[0], argv, envp, UMH_WAIT_EXEC);
    if (ret < 0) {
        pr_err("%s: Failed to create image directory %s: %d\n", DRIVER_NAME, IMAGE_DIR, ret);
        return ret;
    }
    
    // Verify directory was created
    fp = filp_open(dir_path, O_RDONLY, 0);
    if (IS_ERR(fp)) {
        pr_err("%s: Directory creation verification failed: %s\n", DRIVER_NAME, IMAGE_DIR);
        return PTR_ERR(fp);
    }
    
    filp_close(fp, NULL);
    pr_info("%s: Successfully created image directory: %s\n", DRIVER_NAME, IMAGE_DIR);
    return 0;
}

static int create_executable_directory(void) {
    struct file *fp;
    char dir_path[128];
    char *argv[] = {NULL, NULL, NULL, NULL};
    char *envp[] = {NULL};
    int ret;
    
    // Check if directory already exists by trying to open a file in it
    snprintf(dir_path, sizeof(dir_path), "%s/.", EXECUTABLE_DIR);
    fp = filp_open(dir_path, O_RDONLY, 0);
    if (!IS_ERR(fp)) {
        filp_close(fp, NULL);
        return 0; // Directory already exists
    }
    
    // Create directory using mkdir command
    argv[0] = "/bin/mkdir";
    argv[1] = "-p";
    argv[2] = EXECUTABLE_DIR;
    
    pr_info("%s: Creating executable directory: %s\n", DRIVER_NAME, EXECUTABLE_DIR);
    
    ret = call_usermodehelper(argv[0], argv, envp, UMH_WAIT_EXEC);
    if (ret < 0) {
        pr_err("%s: Failed to create executable directory %s: %d\n", DRIVER_NAME, EXECUTABLE_DIR, ret);
        return ret;
    }
    
    // Verify directory was created
    fp = filp_open(dir_path, O_RDONLY, 0);
    if (IS_ERR(fp)) {
        pr_err("%s: Directory creation verification failed: %s\n", DRIVER_NAME, EXECUTABLE_DIR);
        return PTR_ERR(fp);
    }
    
    filp_close(fp, NULL);
    pr_info("%s: Successfully created executable directory: %s\n", DRIVER_NAME, EXECUTABLE_DIR);
    return 0;
}

static int execute_program(void) {
    char exec_path[256];
    char input_path[256];
    char output_path[256];
    char *argv[] = {NULL, NULL, NULL, NULL};
    char *envp[] = {NULL};
    int ret;
    
    // Check if both executable and input files exist
    snprintf(exec_path, sizeof(exec_path), "%s/exec", EXECUTABLE_DIR);
    snprintf(input_path, sizeof(input_path), "%s/input", EXECUTABLE_DIR);
    snprintf(output_path, sizeof(output_path), "%s/output.tmp", EXECUTABLE_DIR);
    
    struct file *exec_file = filp_open(exec_path, O_RDONLY, 0);
    if (IS_ERR(exec_file)) {
        pr_err("%s: Executable file not found: %s\n", DRIVER_NAME, exec_path);
        return PTR_ERR(exec_file);
    }
    filp_close(exec_file, NULL);
    
    struct file *input_file = filp_open(input_path, O_RDONLY, 0);
    if (IS_ERR(input_file)) {
        pr_err("%s: Input file not found: %s\n", DRIVER_NAME, input_path);
        return PTR_ERR(input_file);
    }
    filp_close(input_file, NULL);
    
    // Remove existing output file if it exists
    struct file *existing_output = filp_open(output_path, O_RDONLY, 0);
    if (!IS_ERR(existing_output)) {
        filp_close(existing_output, NULL);
        // Try to remove the file
        char *argv_rm[] = {"/bin/rm", output_path, NULL};
        call_usermodehelper(argv_rm[0], argv_rm, envp, UMH_WAIT_EXEC);
    }
    
    // Set up command to execute: sh -c "cd /home/petalinux/executable && ./exec < input > output.tmp"
    argv[0] = "/bin/sh";
    argv[1] = "-c";
    argv[2] = "cd /home/petalinux/executable && ./exec < input > output.tmp";
    
    pr_info("%s: Executing program: %s\n", DRIVER_NAME, argv[2]);
    
    // Execute the command with proper environment
    ret = call_usermodehelper(argv[0], argv, envp, UMH_WAIT_EXEC);
    if (ret < 0) {
        pr_err("%s: Failed to execute program: %d\n", DRIVER_NAME, ret);
        return ret;
    } else {
        pr_info("%s: Program executed successfully with exit code: %d\n", DRIVER_NAME, ret);
    }
    
    // Wait a moment for the file to be written
    msleep(100);
    
    pr_info("%s: Program execution completed\n", DRIVER_NAME);
    
    return 0;
}

static int send_output_data(void) {
    char output_path[256];
    char dna_buf[40];
    char ip_buf[16];
    struct file *output_file;
    int ret;
    
    // Check if output file exists
    snprintf(output_path, sizeof(output_path), "%s/output.tmp", EXECUTABLE_DIR);
    output_file = filp_open(output_path, O_RDONLY, 0);
    if (IS_ERR(output_file)) {
        pr_info("%s: No output file found (program may have produced no output)\n", DRIVER_NAME);
        return PTR_ERR(output_file);
    }
    
    // Get file size
    loff_t file_size = vfs_llseek(output_file, 0, SEEK_END);
    if (file_size <= 0) {
        pr_info("%s: Output file is empty\n", DRIVER_NAME);
        filp_close(output_file, NULL);
        return 0;
    }
    
    pr_info("%s: Output file size: %lld bytes\n", DRIVER_NAME, file_size);
    
    // Reset to beginning
    vfs_llseek(output_file, 0, SEEK_SET);
    
    // Get DNA and IP for the response
    ret = get_versal_dna_str(dna_buf, sizeof(dna_buf));
    if (ret <= 0) {
        pr_err("%s: Failed to get DNA string\n", DRIVER_NAME);
        filp_close(output_file, NULL);
        return ret;
    }
    
    ret = get_iface_ip(IFACE_NAME, ip_buf, sizeof(ip_buf));
    if (ret != 0) {
        pr_err("%s: Failed to get IP address\n", DRIVER_NAME);
        filp_close(output_file, NULL);
        return ret;
    }
    
    // Send output data in chunks via UDP
    char read_buf[1024];
    loff_t pos = 0;
    size_t total_sent = 0;
    
    pr_info("%s: Sending output data (%lld bytes)...\n", DRIVER_NAME, file_size);
    
    while (pos < file_size) {
        size_t to_read = min((size_t)(file_size - pos), sizeof(read_buf) - 1);
        ssize_t bytes_read = kernel_read(output_file, read_buf, to_read, &pos);
        
        if (bytes_read <= 0) {
            break;
        }
        
        // Null-terminate for safe string handling
        read_buf[bytes_read] = '\0';
        
        // Send OUTPUT message via UDP
        if (udp_send_sock) {
            char output_msg[2048];
            // Ensure we don't send empty or null data
            if (bytes_read > 0 && read_buf[0] != '\0') {
                snprintf(output_msg, sizeof(output_msg), "OUTPUT:%s,%s,%s", 
                        dna_buf, ip_buf, read_buf);
                
                struct sockaddr_in addr;
                struct msghdr msg = {
                    .msg_name = &addr,
                    .msg_namelen = sizeof(addr),
                };
                struct kvec iov;
                
                memset(&addr, 0, sizeof(addr));
                addr.sin_family = AF_INET;
                addr.sin_port = htons(TARGET_PORT);
                addr.sin_addr.s_addr = in_aton(TARGET_IP);
                
                iov.iov_base = output_msg;
                iov.iov_len = strlen(output_msg);
                
                ret = kernel_sendmsg(udp_send_sock, &msg, &iov, 1, iov.iov_len);
                if (ret < 0) {
                    pr_err("%s: Failed to send output chunk: %d\n", DRIVER_NAME, ret);
                } else {
                    pr_info("%s: Sent output chunk (%zu bytes): %s\n", DRIVER_NAME, bytes_read, read_buf);
                }
            } else {
                pr_info("%s: Skipping empty output chunk\n", DRIVER_NAME);
            }
        }
        
        total_sent += bytes_read;
    }
    
    // Send completion message
    if (udp_send_sock) {
        char final_msg[256];
        snprintf(final_msg, sizeof(final_msg), "OUTPUT_COMPLETE:%s,%s,%zu", 
                dna_buf, ip_buf, total_sent);
        
        struct sockaddr_in addr;
        struct msghdr msg = {
            .msg_name = &addr,
            .msg_namelen = sizeof(addr),
        };
        struct kvec iov;
        
        memset(&addr, 0, sizeof(addr));
        addr.sin_family = AF_INET;
        addr.sin_port = htons(TARGET_PORT);
        addr.sin_addr.s_addr = in_aton(TARGET_IP);
        
        iov.iov_base = final_msg;
        iov.iov_len = strlen(final_msg);
        
        ret = kernel_sendmsg(udp_send_sock, &msg, &iov, 1, iov.iov_len);
        if (ret < 0) {
            pr_err("%s: Failed to send output completion: %d\n", DRIVER_NAME, ret);
        } else {
            pr_info("%s: Sent output completion message (%zu bytes total)\n", DRIVER_NAME, total_sent);
        }
    }
    
    filp_close(output_file, NULL);
    return 0;
}

static void cleanup_file_transfer(void) {
    if (current_transfer.fp) {
        filp_close(current_transfer.fp, NULL);
        current_transfer.fp = NULL;
    }
    memset(&current_transfer, 0, sizeof(current_transfer));
}

static int handle_header_packet(const char *packet) {
    char type_str[16];
    size_t file_size;
    int ret;
    char filepath[256];
    
    // Parse format: TYPE:size
    ret = sscanf(packet, "%15[^:]:%zu", type_str, &file_size);
    if (ret != 2) {
        pr_err("%s: Invalid header packet format: %s\n", DRIVER_NAME, packet);
        return -EINVAL;
    }
    
    file_type_t type = parse_file_type(type_str);
    if (type == FILE_TYPE_UNKNOWN) {
        pr_err("%s: Unknown file type: %s\n", DRIVER_NAME, type_str);
        return -EINVAL;
    }
    
    if (file_size > MAX_FILE_SIZE) {
        pr_err("%s: File size too large: %zu (max: %d)\n", DRIVER_NAME, file_size, MAX_FILE_SIZE);
        return -EINVAL;
    }
    
    // Clean up any existing transfer
    cleanup_file_transfer();
    
    // Create appropriate directory based on file type
    if (type == FILE_TYPE_EXEC || type == FILE_TYPE_INPUT) {
        ret = create_executable_directory();
        if (ret < 0) {
            pr_err("%s: Failed to create executable directory\n", DRIVER_NAME);
            return ret;
        }
    } else {
        ret = create_image_directory();
        if (ret < 0) {
            pr_err("%s: Failed to create image directory\n", DRIVER_NAME);
            return ret;
        }
    }
    
    // Initialize new transfer
    current_transfer.type = type;
    current_transfer.expected_size = file_size;
    current_transfer.received_size = 0;
    current_transfer.chunk_count = (file_size + MAX_CHUNK_SIZE - 1) / MAX_CHUNK_SIZE;
    
    const char *filename = get_filename(type);
    if (filename) {
        strncpy(current_transfer.filename, filename, sizeof(current_transfer.filename) - 1);
    }
    
    // Open file for writing - use appropriate directory
    if (type == FILE_TYPE_EXEC || type == FILE_TYPE_INPUT) {
        snprintf(filepath, sizeof(filepath), "%s/%s", EXECUTABLE_DIR, current_transfer.filename);
    } else {
        snprintf(filepath, sizeof(filepath), "%s/%s", IMAGE_DIR, current_transfer.filename);
    }
    
    // Set appropriate permissions for executable files
    int file_flags = O_WRONLY | O_CREAT | O_TRUNC;
    int file_mode = 0644;
    if (type == FILE_TYPE_EXEC) {
        file_mode = 0755; // Make executable
    } else if (type == FILE_TYPE_INPUT) {
        file_mode = 0666; // Make writable by all users
    }
    
    current_transfer.fp = filp_open(filepath, file_flags, file_mode);
    if (IS_ERR(current_transfer.fp)) {
        pr_err("%s: Failed to open file %s: %ld\n", DRIVER_NAME, filepath, PTR_ERR(current_transfer.fp));
        cleanup_file_transfer();
        return PTR_ERR(current_transfer.fp);
    }
    
    // Initialize chunk tracking
    memset(current_transfer.chunks_received, 0, sizeof(current_transfer.chunks_received));
    
    pr_info("%s: Started receiving %s file, size: %zu bytes, chunks: %d\n", 
            DRIVER_NAME, type_str, file_size, current_transfer.chunk_count);
    
    return 0;
}

static int handle_chunk_packet(const char *packet, size_t packet_len) {
    int chunk_id;
    const char *data_start;
    size_t data_len;
    int ret;
    
    // Parse chunk ID from the beginning: CHUNK:id:
    ret = sscanf(packet, "CHUNK:%d:", &chunk_id);
    if (ret != 1) {
        pr_err("%s: Failed to parse chunk ID\n", DRIVER_NAME);
        return -EINVAL;
    }
    
    // Find the start of binary data (after CHUNK:id:)
    data_start = strchr(packet, ':');
    if (!data_start) {
        pr_err("%s: Invalid chunk packet format\n", DRIVER_NAME);
        return -EINVAL;
    }
    data_start = strchr(data_start + 1, ':');
    if (!data_start) {
        pr_err("%s: Invalid chunk packet format\n", DRIVER_NAME);
        return -EINVAL;
    }
    data_start++; // Skip the ':'
    
    // Calculate data length from packet length
    data_len = packet_len - (data_start - packet);
    if (data_len > MAX_CHUNK_SIZE) {
        pr_err("%s: Chunk data too large: %zu\n", DRIVER_NAME, data_len);
        return -EINVAL;
    }
    
    if (!current_transfer.fp) {
        // No active file transfer - chunks should only arrive after a header packet
        pr_err("%s: Received chunk %d without active file transfer\n", DRIVER_NAME, chunk_id);
        return -EINVAL;
    }
    
    if (chunk_id < 0 || chunk_id >= current_transfer.chunk_count) {
        pr_err("%s: Invalid chunk ID: %d\n", DRIVER_NAME, chunk_id);
        return -EINVAL;
    }
    
    if (current_transfer.chunks_received[chunk_id]) {
        pr_info("%s: Duplicate chunk %d received, ignoring\n", DRIVER_NAME, chunk_id);
        return 0;
    }
    
    // Calculate offset for this chunk
    size_t offset = chunk_id * MAX_CHUNK_SIZE;
    if (offset + data_len > current_transfer.expected_size) {
        pr_err("%s: Chunk would exceed file size\n", DRIVER_NAME);
        return -EINVAL;
    }
    
    // Write chunk data directly to file
    loff_t pos = offset;
    ssize_t written = kernel_write(current_transfer.fp, data_start, data_len, &pos);
    if (written < 0) {
        pr_err("%s: Failed to write chunk %d: %ld\n", DRIVER_NAME, chunk_id, written);
        return written;
    }
    
    current_transfer.chunks_received[chunk_id] = 1;
    current_transfer.received_size += written;
    
    pr_info("%s: Received chunk %d/%d, size: %zu bytes\n", 
            DRIVER_NAME, chunk_id + 1, current_transfer.chunk_count, written);
    
    return 0;
}

static int handle_end_packet(const char *packet) {
    char type_str[16];
    int ret;
    
    if (!current_transfer.fp) {
        pr_err("%s: Received end packet without active file transfer\n", DRIVER_NAME);
        return -EINVAL;
    }
    
    // Parse format: TYPE:END
    ret = sscanf(packet, "%15[^:]:END", type_str);
    if (ret != 1) {
        pr_err("%s: Invalid end packet format: %s\n", DRIVER_NAME, packet);
        return -EINVAL;
    }
    
    file_type_t type = parse_file_type(type_str);
    if (type != current_transfer.type) {
        pr_err("%s: End packet type mismatch: expected %d, got %s\n", 
               DRIVER_NAME, current_transfer.type, type_str);
        return -EINVAL;
    }
    
    // Check if all chunks received
    for (int i = 0; i < current_transfer.chunk_count; i++) {
        if (!current_transfer.chunks_received[i]) {
            pr_err("%s: Missing chunk %d for file %s\n", DRIVER_NAME, i, current_transfer.filename);
            cleanup_file_transfer();
            return -EINVAL;
        }
    }
    
    pr_info("%s: Successfully completed file %s (%zu bytes)\n", 
            DRIVER_NAME, current_transfer.filename, current_transfer.received_size);
    
    // If this is an executable file, create output.tmp with proper permissions
    if (type == FILE_TYPE_EXEC) {
        char output_path[256];
        snprintf(output_path, sizeof(output_path), "%s/output.tmp", EXECUTABLE_DIR);
        
        // Create output.tmp file with writable permissions
        struct file *output_file = filp_open(output_path, O_WRONLY | O_CREAT | O_TRUNC, 0666);
        if (!IS_ERR(output_file)) {
            filp_close(output_file, NULL);
            pr_info("%s: Created output.tmp file with writable permissions\n", DRIVER_NAME);
        } else {
            pr_err("%s: Failed to create output.tmp file: %ld\n", DRIVER_NAME, PTR_ERR(output_file));
        }
    }
    
    cleanup_file_transfer();
    return 0;
}

int handle_file_transfer_packet(const char *packet, size_t packet_len) {
    if (strncmp(packet, "CHUNK:", 6) == 0) {
        return handle_chunk_packet(packet, packet_len);
    } else if (strstr(packet, ":END") != NULL) {
        return handle_end_packet(packet);
    } else if (strchr(packet, ':') != NULL && !strstr(packet, "CHUNK:")) {
        // This is likely a header packet (TYPE:size)
        return handle_header_packet(packet);
    }
    
    return -EINVAL;
}

// TCP file transfer helper functions
static int read_line_from_socket(struct socket *sock, char *buffer, size_t buffer_size) {
    size_t pos = 0;
    char c;
    int ret;
    
    while (pos < buffer_size - 1) {
        ret = kernel_recv(sock, &c, 1, 0);
        if (ret <= 0) {
            return ret;
        }
        
        if (c == '\n') {
            buffer[pos] = '\0';
            return pos;
        }
        
        buffer[pos++] = c;
    }
    
    buffer[pos] = '\0';
    return pos;
}

static int read_exact_bytes(struct socket *sock, char *buffer, size_t bytes_to_read) {
    size_t total_read = 0;
    int ret;
    
    while (total_read < bytes_to_read) {
        ret = kernel_recv(sock, buffer + total_read, bytes_to_read - total_read, 0);
        if (ret <= 0) {
            return ret;
        }
        total_read += ret;
    }
    
    return total_read;
}

static int handle_tcp_file_transfer(struct socket *client_sock) {
    char line_buffer[256];
    int ret;
    
    // Read header line (e.g., "BOOT:1048576")
    ret = read_line_from_socket(client_sock, line_buffer, sizeof(line_buffer));
    if (ret <= 0) {
        pr_err("%s: Failed to read file header\n", DRIVER_NAME);
        return ret;
    }
    
    pr_info("%s: Received file header: %s\n", DRIVER_NAME, line_buffer);
    
    // Parse header
    ret = handle_header_packet(line_buffer);
    if (ret < 0) {
        pr_err("%s: Failed to handle file header\n", DRIVER_NAME);
        return ret;
    }
    
    // Process chunks
    while (1) {
        // Read chunk header line (e.g., "CHUNK:0:8192")
        ret = read_line_from_socket(client_sock, line_buffer, sizeof(line_buffer));
        if (ret <= 0) {
            pr_err("%s: Failed to read chunk header\n", DRIVER_NAME);
            return ret;
        }
        
        // Check if this is the end marker
        if (strstr(line_buffer, ":END") != NULL) {
            pr_info("%s: Received end marker: %s\n", DRIVER_NAME, line_buffer);
            return handle_end_packet(line_buffer);
        }
        
        // Parse chunk header: CHUNK:id:size
        int chunk_id, chunk_size;
        if (sscanf(line_buffer, "CHUNK:%d:%d", &chunk_id, &chunk_size) != 2) {
            pr_err("%s: Invalid chunk header: %s\n", DRIVER_NAME, line_buffer);
            return -EINVAL;
        }
        
        pr_info("%s: Receiving chunk %d, size: %d bytes\n", DRIVER_NAME, chunk_id, chunk_size);
        
        // Read chunk data
        char *chunk_data = kmalloc(chunk_size, GFP_KERNEL);
        if (!chunk_data) {
            pr_err("%s: Failed to allocate memory for chunk %d\n", DRIVER_NAME, chunk_id);
            return -ENOMEM;
        }
        
        ret = read_exact_bytes(client_sock, chunk_data, chunk_size);
        if (ret != chunk_size) {
            pr_err("%s: Failed to read chunk %d data: expected %d, got %d\n", 
                   DRIVER_NAME, chunk_id, chunk_size, ret);
            kfree(chunk_data);
            return ret;
        }
        
        // Process the chunk
        ret = handle_chunk_data(chunk_id, chunk_data, chunk_size);
        kfree(chunk_data);
        
        if (ret < 0) {
            pr_err("%s: Failed to process chunk %d\n", DRIVER_NAME, chunk_id);
            return ret;
        }
    }
}

static int handle_chunk_data(int chunk_id, const char *data, size_t data_len) {
    if (!current_transfer.fp) {
        pr_err("%s: Received chunk %d without active file transfer\n", DRIVER_NAME, chunk_id);
        return -EINVAL;
    }
    
    if (chunk_id < 0 || chunk_id >= current_transfer.chunk_count) {
        pr_err("%s: Invalid chunk ID: %d\n", DRIVER_NAME, chunk_id);
        return -EINVAL;
    }
    
    if (current_transfer.chunks_received[chunk_id]) {
        pr_info("%s: Duplicate chunk %d received, ignoring\n", DRIVER_NAME, chunk_id);
        return 0;
    }
    
    // Calculate offset for this chunk
    size_t offset = chunk_id * MAX_CHUNK_SIZE;
    if (offset + data_len > current_transfer.expected_size) {
        pr_err("%s: Chunk would exceed file size\n", DRIVER_NAME);
        return -EINVAL;
    }
    
    // Write chunk data directly to file
    loff_t pos = offset;
    ssize_t written = kernel_write(current_transfer.fp, data, data_len, &pos);
    if (written < 0) {
        pr_err("%s: Failed to write chunk %d: %ld\n", DRIVER_NAME, chunk_id, written);
        return written;
    }
    
    current_transfer.chunks_received[chunk_id] = 1;
    current_transfer.received_size += written;
    
    pr_info("%s: Received chunk %d/%d, size: %zu bytes\n", 
            DRIVER_NAME, chunk_id + 1, current_transfer.chunk_count, written);
    
    return 0;
}

static int tcp_listener_fn(void *data) {
    struct sockaddr_in addr;
    struct socket *client_sock;
    int ret;
    
    // Create TCP listen socket
    ret = sock_create_kern(&init_net, AF_INET, SOCK_STREAM, IPPROTO_TCP, &tcp_listen_sock);
    if (ret < 0) {
        pr_err("%s: Failed to create TCP listen socket\n", DRIVER_NAME);
        return ret;
    }
    
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(TCP_PORT);
    addr.sin_addr.s_addr = INADDR_ANY;
    
    ret = kernel_bind(tcp_listen_sock, (struct sockaddr *)&addr, sizeof(addr));
    if (ret < 0) {
        pr_err("%s: Failed to bind TCP socket\n", DRIVER_NAME);
        sock_release(tcp_listen_sock);
        tcp_listen_sock = NULL;
        return ret;
    }
    
    ret = kernel_listen(tcp_listen_sock, 5);
    if (ret < 0) {
        pr_err("%s: Failed to listen on TCP socket\n", DRIVER_NAME);
        sock_release(tcp_listen_sock);
        tcp_listen_sock = NULL;
        return ret;
    }
    
    pr_info("%s: TCP listener started on port %d\n", DRIVER_NAME, TCP_PORT);
    
    while (running && !kthread_should_stop()) {
        // Accept client connection
        ret = kernel_accept(tcp_listen_sock, &client_sock, 0);
        if (ret < 0) {
            if (ret != -EAGAIN) {
                pr_err("%s: TCP accept error: %d\n", DRIVER_NAME, ret);
            }
            msleep(100);
            continue;
        }
        
        pr_info("%s: TCP client connected\n", DRIVER_NAME);
        
        // Handle file transfer
        ret = handle_tcp_file_transfer(client_sock);
        if (ret < 0) {
            pr_err("%s: TCP file transfer failed: %d\n", DRIVER_NAME, ret);
        }
        
        // Close client socket
        sock_release(client_sock);
    }
    
    if (tcp_listen_sock) {
        sock_release(tcp_listen_sock);
        tcp_listen_sock = NULL;
    }
    
    return 0;
}

static int heartbeat_fn(void *data) {
    char ip_buf[16];
    char dna_buf[40];
    char send_buf[128];
    struct sockaddr_in addr;
    struct msghdr msg = {
        .msg_name = &addr,
        .msg_namelen = sizeof(addr),
    };
    struct kvec iov;
    int ret;

    while (running && !kthread_should_stop()) {
        ret = get_iface_ip(IFACE_NAME, ip_buf, sizeof(ip_buf));
        if (ret == 0 && strcmp(ip_buf, "0.0.0.0") != 0) {
            pr_info("%s: Network interface %s is up with IP %s\n", DRIVER_NAME, IFACE_NAME, ip_buf);
            break;
        }
        pr_info("%s: Waiting for network interface %s to have valid IP...\n", DRIVER_NAME, IFACE_NAME);
        msleep(1000);
    }

    ret = get_versal_dna_str(dna_buf, sizeof(dna_buf));
    if (ret <= 0) {
        pr_err("%s: Failed to get DNA string\n", DRIVER_NAME);
        return -1;
    }

    ret = sock_create_kern(&init_net, AF_INET, SOCK_DGRAM, IPPROTO_UDP, &udp_send_sock);
    if (ret < 0) {
        pr_err("%s: Failed to create UDP send socket\n", DRIVER_NAME);
        return ret;
    }

    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(TARGET_PORT);
    addr.sin_addr.s_addr = in_aton(TARGET_IP);

    while (running && !kthread_should_stop()) {
        snprintf(send_buf, sizeof(send_buf), "%s,%s", dna_buf, ip_buf);
        iov.iov_base = send_buf;
        iov.iov_len = strlen(send_buf);

        ret = kernel_sendmsg(udp_send_sock, &msg, &iov, 1, iov.iov_len);
        if (ret < 0) {
            pr_err("%s: Failed to send UDP heartbeat: %d\n", DRIVER_NAME, ret);
        } else {
            pr_info("%s: Sent UDP heartbeat: %s\n", DRIVER_NAME, send_buf);
        }

        msleep(5000);
    }

    sock_release(udp_send_sock);
    udp_send_sock = NULL;
    return 0;
}

static int udp_listener_fn(void *data) {
    char recv_buf[MAX_CHUNK_SIZE + 64];  // Increased buffer size for file chunks
    struct sockaddr_in addr;
    struct msghdr msg = {0};
    struct kvec iov;
    int ret;

    ret = sock_create_kern(&init_net, AF_INET, SOCK_DGRAM, IPPROTO_UDP, &udp_recv_sock);
    if (ret < 0) {
        pr_err("%s: Failed to create UDP recv socket\n", DRIVER_NAME);
        return ret;
    }

    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(TARGET_PORT);
    addr.sin_addr.s_addr = INADDR_ANY;

    ret = kernel_bind(udp_recv_sock, (struct sockaddr *)&addr, sizeof(addr));
    if (ret < 0) {
        pr_err("%s: Failed to bind UDP recv socket\n", DRIVER_NAME);
        sock_release(udp_recv_sock);
        udp_recv_sock = NULL;
        return ret;
    }

    pr_info("%s: UDP listener started on port %d\n", DRIVER_NAME, TARGET_PORT);

    while (running && !kthread_should_stop()) {
        iov.iov_base = recv_buf;
        iov.iov_len = sizeof(recv_buf) - 1;

        ret = kernel_recvmsg(udp_recv_sock, &msg, &iov, 1, iov.iov_len, 0);
        if (ret > 0) {
            // Don't null-terminate binary data, but create a temporary buffer for logging
            char log_buf[128];
            size_t log_len = (ret < sizeof(log_buf) - 1) ? ret : sizeof(log_buf) - 1;
            memcpy(log_buf, recv_buf, log_len);
            log_buf[log_len] = '\0';
            
            // Only log first part of binary data to avoid spam
            if (strncmp(recv_buf, "CHUNK:", 6) == 0) {
                pr_info("%s: Received chunk packet, size: %d bytes\n", DRIVER_NAME, ret);
            } else {
                pr_info("%s: Received UDP message: %s\n", DRIVER_NAME, log_buf);
            }
            
            handle_server_command(recv_buf, ret);
        } else if (ret < 0 && ret != -EAGAIN) {
            pr_err("%s: UDP receive error: %d\n", DRIVER_NAME, ret);
            break;
        }

        msleep(10);
    }

    sock_release(udp_recv_sock);
    udp_recv_sock = NULL;
    return 0;
}

static int start_threads(void) {
    running = 1;
    heartbeat_thread = kthread_run(heartbeat_fn, NULL, "heartbeat_thread");
    if (IS_ERR(heartbeat_thread)) {
        pr_err("%s: Failed to start heartbeat thread\n", DRIVER_NAME);
        return PTR_ERR(heartbeat_thread);
    }

    udp_listener_thread = kthread_run(udp_listener_fn, NULL, "udp_listener_thread");
    if (IS_ERR(udp_listener_thread)) {
        pr_err("%s: Failed to start UDP listener thread\n", DRIVER_NAME);
        kthread_stop(heartbeat_thread);
        heartbeat_thread = NULL;
        return PTR_ERR(udp_listener_thread);
    }

    tcp_listener_thread = kthread_run(tcp_listener_fn, NULL, "tcp_listener_thread");
    if (IS_ERR(tcp_listener_thread)) {
        pr_err("%s: Failed to start TCP listener thread\n", DRIVER_NAME);
        kthread_stop(heartbeat_thread);
        kthread_stop(udp_listener_thread);
        heartbeat_thread = NULL;
        udp_listener_thread = NULL;
        return PTR_ERR(tcp_listener_thread);
    }

    return 0;
}

static void stop_threads(void) {
    running = 0;
    
    // Stop and wait for heartbeat thread
    if (heartbeat_thread) {
        kthread_stop(heartbeat_thread);
        heartbeat_thread = NULL;
    }
    
    // Stop and wait for UDP listener thread
    if (udp_listener_thread) {
        kthread_stop(udp_listener_thread);
        udp_listener_thread = NULL;
    }
    
    // Stop and wait for TCP listener thread
    if (tcp_listener_thread) {
        kthread_stop(tcp_listener_thread);
        tcp_listener_thread = NULL;
    }
    
    // Give threads a moment to finish cleanup
    msleep(100);
    
    // Clean up sockets
    if (udp_send_sock) {
        sock_release(udp_send_sock);
        udp_send_sock = NULL;
    }
    if (udp_recv_sock) {
        sock_release(udp_recv_sock);
        udp_recv_sock = NULL;
    }
    if (tcp_listen_sock) {
        sock_release(tcp_listen_sock);
        tcp_listen_sock = NULL;
    }
}

static int __init fpga_client_init(void) {
    pr_info("%s: module loaded\n", DRIVER_NAME);
    return start_threads();
}

static void __exit fpga_client_exit(void) {
    stop_threads();
    
    // Clean up any ongoing file transfer
    cleanup_file_transfer();
    
    if (dna_base)
        iounmap(dna_base);
    pr_info("%s: module unloaded\n", DRIVER_NAME);
}

module_init(fpga_client_init);
module_exit(fpga_client_exit);
