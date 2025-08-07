// SPDX-License-Identifier: GPL
// Authors: Anton Melnychuk, Nathan Abebe
//
// fpgafs - FPGA management file system

//!============================================================================
//!  Includes
//!============================================================================

#include <linux/module.h>
#include <linux/kernel.h>
#include <linux/netlink.h>
#include <net/sock.h>
#include <linux/skbuff.h>
#include <linux/init.h>
#include <linux/debugfs.h>
#include <linux/slab.h>
#include <linux/mutex.h>
#include <linux/uaccess.h>
#include <linux/string.h>
#include <linux/jiffies.h>
#include <linux/time.h>
#include <linux/delay.h>

//!============================================================================
//!  Macros
//!============================================================================

// Communicate with the userspace daemon via Netlink
#define NETLINK_USER 31

// Versal DNA is a 128 bit unique identifier
#define DNA_SIZE 128

// IP address size (IPv4)
#define IP_SIZE 32

// TODO: make it scalable
// Maximum size of the output buffer for executable output
#define MAX_OUTPUT_BUFFER_SIZE (10 * 1024 * 1024)

//!============================================================================
//!  FPGA struct
//!============================================================================

struct fpgafs_device {
    char dna[DNA_SIZE];
    char ip[IP_SIZE];
    struct dentry *dentry;

    //! Metadata files
    // Read to get the IP of the FPGA
    struct dentry *ip_file;
    // Read to get the state of the FPGA (OPERATIONAL or DOWN)
    struct dentry *state_file;

    //! Programming logic configuration interface
    // Directory for programming logic files
    struct dentry *pl_dir;
    // Write the path to the image files to load (e.g., petalinux-project/images/linux)
    struct dentry *image_file;
    // Write 1 to configure the FPGA
    struct dentry *configure_file;
    // Write 1 to reboot the FPGA
    struct dentry *reboot_file;

    //! Processing system executable interface
    // Directory for processing system files
    struct dentry *ps_dir;
    // Write the path to the executable file to load (e.g., petalinux-project/executable)
    struct dentry *executable_file;
    // Write the path to the input file (e.g., petalinux-project/input)
    struct dentry *input_file;
    // Write 1 to run the executable
    struct dentry *run_file;
    // Read to get the output of the executable
    struct dentry *output_file;

    //! Output buffer management
    char *output;
    size_t output_size;
    size_t output_pos;
    bool output_ready;
    struct mutex output_lock;

    struct list_head list;
    unsigned long last_heartbeat;
};

//!============================================================================
//!  Function declarations
//!============================================================================

static struct fpgafs_device *find_device(const char *dna);
static void fpgafs_recv_msg(struct sk_buff *skb);
static void register_fpga(const char *dna, const char *ip);
static void update_fpga(struct fpgafs_device *dev, const char *ip);
static int create_debugfs_entries(struct fpgafs_device *dev);
static void process_output_data(const char *dna, const char *data);
static int fpgafs_send_msg(const char *msg);
static void cleanup_devices(void);

//!============================================================================
//!  Global variables
//!============================================================================

// Netlink socket and userspace daemon pid for communication
static struct sock *nl_sk = NULL;
static uint32_t userspace_pid = 0;

// fpgafs root directory
static struct dentry *fpgafs_root = NULL;
static struct dentry *by_dna_dir = NULL;

// List of registered devices with mutex protection
static LIST_HEAD(device_list);
static DEFINE_MUTEX(device_list_lock);

//!============================================================================
//!  File operation functions
//!============================================================================

/**
 * fpgafs: read the IP address of the FPGA
 * @param file: the file pointer
 * @param buf: user buffer to read into
 * @param len: length of the user buffer
 * @param ppos: file position pointer
 * @return number of bytes read or error code
 */
static ssize_t ip_read(struct file *file, char __user *buf, size_t len, loff_t *ppos) {
    struct fpgafs_device *dev = file->private_data;
    char ipbuf[IP_SIZE];
    mutex_lock(&device_list_lock);
    strscpy(ipbuf, dev->ip, IP_SIZE);
    mutex_unlock(&device_list_lock);
    strcat(ipbuf, "\n");
    return simple_read_from_buffer(buf, len, ppos, ipbuf, strlen(ipbuf));
}

/**
 * fpgafs: read the state of the FPGA (OPERATIONAL or DOWN depending on heartbeat)
 * @param file the file pointer
 * @param buf user buffer to read into
 * @param len length of the user buffer
 * @param ppos file position pointer
 * @return number of bytes read or error code
 */
static ssize_t state_read(struct file *file, char __user *buf, size_t len, loff_t *ppos)
{
    struct fpgafs_device *dev = file->private_data;
    char statebuf[16];
    unsigned long current_time = jiffies;
    unsigned long heartbeat_threshold = 10 * HZ;
    
    mutex_lock(&device_list_lock);
    if (current_time - dev->last_heartbeat < heartbeat_threshold)
    {
        strscpy(statebuf, "OPERATIONAL", sizeof(statebuf));
    } 
    else
    {
        strscpy(statebuf, "DOWN", sizeof(statebuf));
    }
    mutex_unlock(&device_list_lock);
    
    strcat(statebuf, "\n");
    return simple_read_from_buffer(buf, len, ppos, statebuf, strlen(statebuf));
}

/**
 * fpgafs: write the image file path to load from
 * @param file the file pointer
 * @param buf user buffer to write from
 * @param len length of the user buffer
 * @param ppos file position pointer
 * @return number of bytes written or error code
 */
static ssize_t image_write(struct file *file, const char __user *buf, size_t len, loff_t *ppos)
{
    struct fpgafs_device *dev = file->private_data;
    int msg_size = PATH_MAX + DNA_SIZE + IP_SIZE + 32;
    char *path_buf = kmalloc(PATH_MAX + 1, GFP_KERNEL);
    if (!path_buf)
    {
        pr_err("fpgafs: Failed to allocate path_buf\n");
        return -ENOMEM;
    }
    char *msg = kmalloc(msg_size, GFP_KERNEL);
    if (!msg)
    {
        pr_err("fpgafs: Failed to allocate msg buffer\n");
        kfree(path_buf);
        return -ENOMEM;
    }
    
    if (copy_from_user(path_buf, buf, len))
    {
        pr_err("fpgafs: Failed to copy path from userspace\n");
        kfree(path_buf);
        kfree(msg);
        return -EFAULT;
    }
    path_buf[len] = '\0';
    if (len > 0 && path_buf[len-1] == '\n')
    {
        path_buf[len-1] = '\0';
    }
    
    mutex_lock(&device_list_lock);
    snprintf(msg, msg_size, "image,%s,%s,%s", dev->dna, dev->ip, path_buf);
    kfree(path_buf);
    mutex_unlock(&device_list_lock);
    pr_info("fpgafs: image_write called for DNA=%s IP=%s PATH=%s\n", dev->dna, dev->ip, path_buf);
    
    int unicast_result = fpgafs_send_msg(msg);
    kfree(msg);
    if (unicast_result < 0)
    {
        pr_err("fpgafs: Failed to unicast Netlink message to PID %u: %d\n", userspace_pid, unicast_result);
        return -EIO;
    }
    pr_info("fpgafs: Successfully sent Netlink image message to userspace PID %u: %s\n", userspace_pid, msg);
    return len;
}

/**
 * fpgafs: write 1 to configure the FPGA
 * @param file the file pointer
 * @param buf user buffer to write from
 * @param len length of the user buffer
 * @param ppos file position pointer
 * @return number of bytes written or error code
 */
static ssize_t configure_write(struct file *file, const char __user *buf, size_t len, loff_t *ppos)
{
    struct fpgafs_device *dev = file->private_data;
    char msg[DNA_SIZE + IP_SIZE + 32];
    mutex_lock(&device_list_lock);
    snprintf(msg, sizeof(msg), "configure,%s,%s", dev->dna, dev->ip);
    mutex_unlock(&device_list_lock);
    pr_info("fpgafs: configure_write called for DNA=%s IP=%s\n", dev->dna, dev->ip);

    int unicast_result = fpgafs_send_msg(msg);
    if (unicast_result < 0)
    {
        pr_err("fpgafs: Failed to unicast Netlink message to PID %u: %d\n", userspace_pid, unicast_result);
        return -EIO;
    }
    pr_info("fpgafs: Successfully sent Netlink configure message to userspace PID %u: %s\n", userspace_pid, msg);
    return len;
}

/**
 * fpgafs: write 1 to reboot the FPGA
 * @param file the file pointer
 * @param buf user buffer to write from
 * @param len length of the user buffer
 * @param ppos file position pointer
 * @return number of bytes written or error code
 */
static ssize_t reboot_write(struct file *file, const char __user *buf, size_t len, loff_t *ppos)
{
    struct fpgafs_device *dev = file->private_data;
    char msg[DNA_SIZE + IP_SIZE + 32];
    mutex_lock(&device_list_lock);
    snprintf(msg, sizeof(msg), "reboot,%s,%s", dev->dna, dev->ip);
    mutex_unlock(&device_list_lock);
    pr_info("fpgafs: reboot_write called for DNA=%s IP=%s\n", dev->dna, dev->ip);
    
    int unicast_result = fpgafs_send_msg(msg);
    if (unicast_result < 0)
    {
        pr_err("fpgafs: Failed to unicast Netlink message to PID %u: %d\n", userspace_pid, unicast_result);
        return -EIO;
    }
    pr_info("fpgafs: Successfully sent Netlink reboot message to userspace PID %u: %s\n", userspace_pid, msg);
    return len;
}

/**
 * fpgafs: write the executable file path to load from
 * @param file the file pointer
 * @param buf user buffer to write from
 * @param len length of the user buffer
 * @param ppos file position pointer
 * @return number of bytes written or error code
 */
static ssize_t executable_write(struct file *file, const char __user *buf, size_t len, loff_t *ppos)
{
    struct fpgafs_device *dev = file->private_data;
    int msg_size = PATH_MAX + DNA_SIZE + IP_SIZE + 32;
    char *path_buf = kmalloc(PATH_MAX + 1, GFP_KERNEL);
    if (!path_buf)
    {
        pr_err("fpgafs: Failed to allocate path_buf\n");
        return -ENOMEM;
    }
    char *msg = kmalloc(msg_size, GFP_KERNEL);
    if (!msg)
    {
        pr_err("fpgafs: Failed to allocate msg buffer\n");
        kfree(path_buf);
        return -ENOMEM;
    }

    if (copy_from_user(path_buf, buf, len))
    {
        pr_err("fpgafs: Failed to copy executable path from userspace\n");
        kfree(path_buf);
        kfree(msg);
        return -EFAULT;
    }
    path_buf[len] = '\0';
    if (len > 0 && path_buf[len-1] == '\n')
    {
        path_buf[len-1] = '\0';
    }

    mutex_lock(&device_list_lock);
    snprintf(msg, msg_size, "executable,%s,%s,%s", dev->dna, dev->ip, path_buf);
    kfree(path_buf);
    mutex_unlock(&device_list_lock);
    pr_info("fpgafs: executable_write called for DNA=%s IP=%s PATH=%s\n", dev->dna, dev->ip, path_buf);

    int unicast_result = fpgafs_send_msg(msg);
    kfree(msg);
    if (unicast_result < 0)
    {
        pr_err("fpgafs: Failed to unicast Netlink message to PID %u: %d\n", userspace_pid, unicast_result);
        return -EIO;
    }
    pr_info("fpgafs: Successfully sent Netlink executable message to userspace PID %u: %s\n", userspace_pid, msg);
    return len;
}

/**
 * fpgafs: write the input file path to load from
 * @param file the file pointer
 * @param buf user buffer to write from
 * @param len length of the user buffer
 * @param ppos file position pointer
 * @return number of bytes written or error code
 */
static ssize_t input_write(struct file *file, const char __user *buf, size_t len, loff_t *ppos)
{
    struct fpgafs_device *dev = file->private_data;
    int msg_size = PATH_MAX + DNA_SIZE + IP_SIZE + 32;
    char *path_buf = kmalloc(PATH_MAX + 1, GFP_KERNEL);
    if (!path_buf)
    {
        pr_err("fpgafs: Failed to allocate path_buf\n");
        return -ENOMEM;
    }
    char *msg = kmalloc(msg_size, GFP_KERNEL);
    if (!msg)
    {
        pr_err("fpgafs: Failed to allocate msg buffer\n");
        kfree(path_buf);
        return -ENOMEM;
    }

    if (copy_from_user(path_buf, buf, len))
    {
        pr_err("fpgafs: Failed to copy input path from userspace\n");
        kfree(path_buf);
        kfree(msg);
        return -EFAULT;
    }
    path_buf[len] = '\0';
    if (len > 0 && path_buf[len - 1] == '\n')
    {
        path_buf[len - 1] = '\0';
    }

    mutex_lock(&device_list_lock);
    snprintf(msg, msg_size, "input,%s,%s,%s", dev->dna, dev->ip, path_buf);
    kfree(path_buf);
    mutex_unlock(&device_list_lock);
    pr_info("fpgafs: input_write called for DNA=%s IP=%s PATH=%s\n", dev->dna, dev->ip, path_buf);

    int unicast_result = fpgafs_send_msg(msg);
    kfree(msg);
    if (unicast_result < 0)
    {
        pr_err("fpgafs: Failed to unicast Netlink message to PID %u: %d\n", userspace_pid, unicast_result);
        return -EIO;
    }
    pr_info("fpgafs: Successfully sent Netlink input message to userspace PID %u: %s\n", userspace_pid, msg);
    return len;
}

/**
 * fpgafs: write 1 to run the executable
 * @param file the file pointer
 * @param buf user buffer to write from
 * @param len length of the user buffer
 * @param ppos file position pointer
 * @return number of bytes written or error code
 */
static ssize_t run_write(struct file *file, const char __user *buf, size_t len, loff_t *ppos)
{
    struct fpgafs_device *dev = file->private_data;
    char msg[DNA_SIZE + IP_SIZE + 32];
    mutex_lock(&device_list_lock);
    snprintf(msg, sizeof(msg), "run,%s,%s", dev->dna, dev->ip);
    mutex_unlock(&device_list_lock);
    pr_info("fpgafs: run_write called for DNA=%s IP=%s\n", dev->dna, dev->ip);
    
    int unicast_result = fpgafs_send_msg(msg);
    if (unicast_result < 0)
    {
        pr_err("fpgafs: Failed to unicast Netlink message to PID %u: %d\n", userspace_pid, unicast_result);
        return -EIO;
    }
    pr_info("fpgafs: Successfully sent Netlink run message to userspace PID %u: %s\n", userspace_pid, msg);
    return len;
}

/**
 * fpgafs: read the output of the executable
 * @param file the file pointer
 * @param buf user buffer to read into
 * @param len length of the user buffer
 * @param ppos file position pointer
 * @return number of bytes read or error code
 */
static ssize_t output_read(struct file *file, char __user *buf, size_t len, loff_t *ppos)
{
    struct fpgafs_device *dev = file->private_data;
    char msg[DNA_SIZE + IP_SIZE + 32];
    int ret;
    
    mutex_lock(&dev->output_lock);
    dev->output_ready = false;
    dev->output_pos = 0;
    kfree(dev->output);
    dev->output = NULL;
    dev->output_size = 0;
    mutex_unlock(&dev->output_lock);
    
    mutex_lock(&device_list_lock);
    snprintf(msg, sizeof(msg), "output,%s,%s", dev->dna, dev->ip);
    mutex_unlock(&device_list_lock);
    pr_info("fpgafs: output_read called for DNA=%s IP=%s\n", dev->dna, dev->ip);
    
    int unicast_result = fpgafs_send_msg(msg);
    if (unicast_result < 0)
    {
        pr_err("fpgafs: Failed to unicast Netlink message to PID %u: %d\n", userspace_pid, unicast_result);
        return -EIO;
    }
    pr_info("fpgafs: Successfully sent Netlink output message to userspace PID %u: %s\n", userspace_pid, msg);
    
    int timeout = 50;
    while (timeout-- > 0)
    {
        msleep(100);
        mutex_lock(&dev->output_lock);
        if (dev->output_ready)
        {
            size_t output_len = dev->output_pos;
            ret = simple_read_from_buffer(buf, len, ppos, dev->output, output_len);
            dev->output_ready = false;
            dev->output_pos = 0;
            kfree(dev->output);
            dev->output = NULL;
            dev->output_size = 0;
            mutex_unlock(&dev->output_lock);
            return ret;
        }
        mutex_unlock(&dev->output_lock);
    }
    pr_info("fpgafs: Timeout waiting for output data\n");
    return 0;
}

//!============================================================================
//!  File operation assignments
//!============================================================================

static const struct file_operations ip_fops = 
{
    .owner = THIS_MODULE,
    .read = ip_read,
    .open = simple_open,
    .llseek = no_llseek,
};

static const struct file_operations state_fops = 
{
    .owner = THIS_MODULE,
    .read = state_read,
    .open = simple_open,
    .llseek = no_llseek,
};

static const struct file_operations image_fops = {
    .owner = THIS_MODULE,
    .write = image_write,
    .open = simple_open,
    .llseek = no_llseek,
};

static const struct file_operations configure_fops = {
    .owner = THIS_MODULE,
    .write = configure_write,
    .open = simple_open,
    .llseek = no_llseek,
};

static const struct file_operations reboot_fops = 
{
    .owner = THIS_MODULE,
    .write = reboot_write,
    .open = simple_open,
    .llseek = no_llseek,
};

static const struct file_operations executable_fops = {
    .owner = THIS_MODULE,
    .write = executable_write,
    .open = simple_open,
    .llseek = no_llseek,
};

static const struct file_operations input_fops = {
    .owner = THIS_MODULE,
    .write = input_write,
    .open = simple_open,
    .llseek = no_llseek,
};

static const struct file_operations run_fops = {
    .owner = THIS_MODULE,
    .write = run_write,
    .open = simple_open,
    .llseek = no_llseek,
};

static const struct file_operations output_fops = {
    .owner = THIS_MODULE,
    .read = output_read,
    .open = simple_open,
    .llseek = no_llseek,
};

//!============================================================================
//!  Module initialization and exit
//!============================================================================

static int __init fpgafs_init(void)
{
    // Initialize the fpgafs filesystem
    fpgafs_root = debugfs_create_dir("fpgafs", NULL);
    if (!fpgafs_root)
    {
        pr_err("fpgafs: Failed to create debugfs root\n");
        return -ENOMEM;
    }
    by_dna_dir = debugfs_create_dir("by-dna", fpgafs_root);
    if (!by_dna_dir)
    {
        debugfs_remove_recursive(fpgafs_root);
        pr_err("fpgafs: Failed to create by-dna dir\n");
        return -ENOMEM;
    }

    // Initialize the kernel userspace communication socket
    struct netlink_kernel_cfg cfg =
    {
        .input = fpgafs_recv_msg,
    };
    nl_sk = netlink_kernel_create(&init_net, NETLINK_USER, &cfg);
    if (!nl_sk)
    {
        debugfs_remove_recursive(fpgafs_root);
        pr_err("fpgafs: Failed to create netlink socket.\n");
        return -ENOMEM;
    }

    pr_info("fpgafs: Kernel module loaded.\n");
    return 0;
}

static void __exit fpgafs_exit(void)
{
    if (nl_sk)
    {
        nl_sk->sk_data_ready = NULL;
        msleep(100);
        netlink_kernel_release(nl_sk);
        nl_sk = NULL;
    }
    
    userspace_pid = 0;
    
    cleanup_devices();
    debugfs_remove_recursive(fpgafs_root);
    
    pr_info("fpgafs: Kernel module unloaded.\n");
}

//!============================================================================
//!  Helper functions
//!============================================================================

/**
 * Given a DNA string, find the corresponding FPGA device in the list.
 * TC: O(n) where n is the number of devices in the list.
 * @param dna the DNA string to search for 
 * @return pointer to the fpgafs_device structure if found, NULL otherwise
 */
static struct fpgafs_device *find_device(const char *dna)
{
    struct fpgafs_device *dev;
    list_for_each_entry(dev, &device_list, list)
    {
        if (strcmp(dev->dna, dna) == 0)
        {
            return dev;
        }
    }
    return NULL;
}

/**
 * Receives a Netlink message from userspace and processes it.
 * TC: O(1) for registration, O(n) for output data where n is number of devices
 * @param skb the socket buffer containing the message
 */
static void fpgafs_recv_msg(struct sk_buff *skb)
{
    struct nlmsghdr *nlh;
    char *payload;
    char dna[DNA_SIZE], ip[IP_SIZE];
    char *comma;
    nlh = nlmsg_hdr(skb);
    payload = (char *)nlmsg_data(nlh);
    if (!payload)
    {
        pr_warn("fpgafs: Received null payload\n");
        return;
    }
    
    userspace_pid = nlh->nlmsg_pid;
    pr_info("fpgafs: Stored userspace PID: %u\n", userspace_pid);
    
    if (strncmp(payload, "OUTPUT_DATA:", 12) == 0)
    {
        comma = strchr(payload + 12, ',');
        if (comma)
        {
            *comma = '\0';
            strscpy(dna, payload + 12, DNA_SIZE);
            process_output_data(dna, comma + 1);   
        }
        else
        {
            pr_warn("fpgafs: Invalid format received: %s\n", payload);
        }
    }
    else
    {
        comma = strchr(payload, ',');
        if (comma)
        {
            *comma = '\0';
            strscpy(dna, payload, DNA_SIZE);
            strscpy(ip, comma + 1, IP_SIZE);
            register_fpga(dna, ip);
        }
        else
        {
            pr_warn("fpgafs: Invalid format received: %s\n", payload);
        }
    }
}

/**
 * Registers an FPGA device with the given DNA and IP address.
 * TC: O(n) where n is the number of devices in the list.
 * @param dna the DNA string of the FPGA
 * @param ip the IP address of the FPGA
 */
static void register_fpga(const char *dna, const char *ip)
{
    struct fpgafs_device *dev;
    mutex_lock(&device_list_lock);
    dev = find_device(dna);
    if (dev)
    {
        update_fpga(dev, ip);
    }
    else
    {
        dev = kzalloc(sizeof(*dev), GFP_KERNEL);
        if (!dev)
        {
            mutex_unlock(&device_list_lock);
            pr_err("fpgafs: Out of memory registering device\n");
            return;
        }
        strscpy(dev->dna, dna, DNA_SIZE);
        strscpy(dev->ip, ip, IP_SIZE);
        dev->output = NULL;
        dev->output_size = 0;
        dev->output_pos = 0;
        dev->output_ready = false;
        mutex_init(&dev->output_lock);
        dev->last_heartbeat = jiffies;
        if (create_debugfs_entries(dev) < 0)
        {
            mutex_unlock(&device_list_lock);
            pr_err("fpgafs: Failed to create debugfs entries for device %s\n", dna);
            kfree(dev);
            return;
        }
        list_add_tail(&dev->list, &device_list);
    }

    mutex_unlock(&device_list_lock);
}

/**
 * Updates the heartbeat and IP address of an existing FPGA device.
 * TC: O(1)
 * @param dev the FPGA device to update
 * @param ip the new IP address to set
 */
static void update_fpga(struct fpgafs_device *dev, const char *ip)
{
    dev->last_heartbeat = jiffies;
    if (strcmp(dev->ip, ip) != 0)
    {
        strscpy(dev->ip, ip, IP_SIZE);
        pr_info("fpgafs: Updated IP for DNA=%s to %s\n", dev->dna, ip);
    }
    else
    {
        pr_info("fpgafs: FPGA DNA=%s with IP=%s exists, heartbeat updated\n", dev->dna, ip);
    }
}

/**
 * Creates debugfs entries for the FPGA device.
 * TC: O(1)
 * @param dev the FPGA device to create entries for
 * @param dirname the directory name for the device in debugfs
 * @return 0 on success, negative error code on failure
 */
static int create_debugfs_entries(struct fpgafs_device *dev)
{
    char dirname[DNA_SIZE];
    snprintf(dirname, sizeof(dirname), "%s", dev->dna);

    int error = 0;
    dev->dentry = debugfs_create_dir(dirname, by_dna_dir);
    if (!dev->dentry) { error = 1; goto fail; }

    dev->ip_file = debugfs_create_file("ip", 0400, dev->dentry, dev, &ip_fops);
    if (!dev->ip_file) { error = 2; goto fail; }
    dev->state_file = debugfs_create_file("state", 0400, dev->dentry, dev, &state_fops);
    if (!dev->state_file) { error = 3; goto fail; }

    dev->pl_dir = debugfs_create_dir("PL", dev->dentry);
    if (!dev->pl_dir) { error = 4; goto fail; }
    dev->image_file = debugfs_create_file("image", 0200, dev->pl_dir, dev, &image_fops);
    if (!dev->image_file) { error = 5; goto fail; }
    dev->configure_file = debugfs_create_file("configure", 0200, dev->pl_dir, dev, &configure_fops);
    if (!dev->configure_file) { error = 6; goto fail; }
    dev->reboot_file = debugfs_create_file("reboot", 0200, dev->pl_dir, dev, &reboot_fops);
    if (!dev->reboot_file) { error = 7; goto fail; }

    dev->ps_dir = debugfs_create_dir("PS", dev->dentry);
    if (!dev->ps_dir) { error = 8; goto fail; }
    dev->executable_file = debugfs_create_file("executable", 0200, dev->ps_dir, dev, &executable_fops);
    if (!dev->executable_file) { error = 9; goto fail; }
    dev->input_file = debugfs_create_file("input", 0200, dev->ps_dir, dev, &input_fops);
    if (!dev->input_file) { error = 10; goto fail; }
    dev->run_file = debugfs_create_file("run", 0200, dev->ps_dir, dev, &run_fops);
    if (!dev->run_file) { error = 11; goto fail; }
    dev->output_file = debugfs_create_file("output", 0400, dev->ps_dir, dev, &output_fops);
    if (!dev->output_file) { error = 12; goto fail; }

    return 0;

fail:
    debugfs_remove_recursive(dev->dentry);
    return -error;
}

/**
 * Processes output data received from the userspace daemon.
 * TC: O(n) where n is the number of devices in the list.
 * @param data the output data string
 */
static void process_output_data(const char *dna, const char *data)
{
    struct fpgafs_device *dev = find_device(dna);
    if (!dev)
    {
        pr_warn("fpgafs: OUTPUT_DATA for unknown DNA %s\n", dna);
        return;
    }
    size_t data_len = strlen(data);

    mutex_lock(&dev->output_lock);
    if (dev->output_size < dev->output_pos + data_len + 1)
    {
        size_t min_required = dev->output_pos + data_len + 1;
        size_t new_size = max(dev->output_size ? dev->output_size * 2 : 1024, min_required);
        if (new_size > MAX_OUTPUT_BUFFER_SIZE)
        {
            pr_err("fpgafs: Output buffer exceeds %d size limit for DNA=%s\n", MAX_OUTPUT_BUFFER_SIZE, dev->dna);
            mutex_unlock(&dev->output_lock);
            return;
        }
        char *new_buf = krealloc(dev->output, new_size, GFP_KERNEL);
        if (!new_buf)
        {
            pr_err("fpgafs: Failed to realloc output buffer\n");
            mutex_unlock(&dev->output_lock);
            return;
        }
        dev->output = new_buf;
        dev->output_size = new_size;
    }
    memcpy(dev->output + dev->output_pos, data, data_len);
    dev->output_pos += data_len;
    dev->output[dev->output_pos] = '\0';
    dev->output_ready = true;
    mutex_unlock(&dev->output_lock);
    pr_info("fpgafs: Received output data from daemon: %s\n", dna);
}

/**
 * Sends a Netlink message to the userspace daemon.
 * TC: O(1)
 * @param msg the message string to send
 * @return 0 on success, negative error code on failure
 */
static int fpgafs_send_msg(const char *msg)
{
    struct sk_buff *skb;
    struct nlmsghdr *nlh;
    int msg_size;

    if (!nl_sk)
    {
        pr_err("fpgafs: Netlink socket is NULL, cannot send configure message\n");
        return -ENODEV;
    }

    if (userspace_pid == 0)
    {
        pr_err("fpgafs: No userspace daemon PID known, cannot send configure message\n");
        return -ENODEV;
    }

    msg_size = strlen(msg) + 1;
    skb = nlmsg_new(msg_size, GFP_KERNEL);
    if (!skb)
    {
        pr_err("fpgafs: Failed to allocate Netlink message buffer\n");
        return -ENOMEM;
    }
    nlh = nlmsg_put(skb, 0, 0, NLMSG_DONE, msg_size, 0);
    if (!nlh) {
        pr_err("fpgafs: Failed to create Netlink message header\n");
        kfree_skb(skb);
        return -ENOMEM;
    }
    memcpy(nlmsg_data(nlh), msg, msg_size);

    return netlink_unicast(nl_sk, skb, userspace_pid, 0);
}

/**
 * Cleans up all devices in the device list.
 * TC: O(n) where n is the number of devices in the list.
 */
static void cleanup_devices(void)
{
    struct fpgafs_device *dev, *tmp;
    mutex_lock(&device_list_lock);
    list_for_each_entry_safe(dev, tmp, &device_list, list)
    {
        debugfs_remove_recursive(dev->dentry);
        list_del(&dev->list);
        kfree(dev->output);
        kfree(dev);
    }
    mutex_unlock(&device_list_lock);
}

module_init(fpgafs_init);
module_exit(fpgafs_exit);

MODULE_LICENSE("GPL");
MODULE_AUTHOR("Anton Melnychuk, Nathan Abebe");
MODULE_DESCRIPTION("FPGA management file system");
MODULE_VERSION("1.0");
MODULE_ALIAS("fpgafs");
