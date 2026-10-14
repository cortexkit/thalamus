#include <errno.h>
#include <stdint.h>
#include <stdlib.h>
#include <sys/types.h>
#include <sys/sysctl.h>

struct thalamus_process_uid {
    pid_t pid;
    uid_t uid;
};

#define THALAMUS_UID_HEADROOM_RECORDS 256
#define THALAMUS_UID_FETCH_ATTEMPTS 4

int thalamus_process_uid_snapshot(struct thalamus_process_uid **entries, size_t *count) {
    if (entries == NULL || count == NULL) {
        return EINVAL;
    }
    *entries = NULL;
    *count = 0;

    int mib[] = {CTL_KERN, KERN_PROC, KERN_PROC_ALL};
    size_t required = 0;
    if (sysctl(mib, 3, NULL, &required, NULL, 0) != 0) {
        return errno;
    }

    const size_t record_size = sizeof(struct kinfo_proc);
    if (record_size == 0 || required % record_size != 0) {
        return EPROTO;
    }
    if (record_size > SIZE_MAX / THALAMUS_UID_HEADROOM_RECORDS) {
        return EOVERFLOW;
    }
    const size_t headroom = record_size * THALAMUS_UID_HEADROOM_RECORDS;
    if (required > SIZE_MAX - headroom) {
        return EOVERFLOW;
    }
    size_t capacity = required + headroom;

    for (unsigned int attempt = 0; attempt < THALAMUS_UID_FETCH_ATTEMPTS; ++attempt) {
        struct kinfo_proc *processes = malloc(capacity);
        if (processes == NULL) {
            return ENOMEM;
        }
        size_t returned = capacity;
        if (sysctl(mib, 3, processes, &returned, NULL, 0) == 0) {
            if (returned > capacity || returned % record_size != 0) {
                free(processes);
                return EPROTO;
            }
            const size_t records = returned / record_size;
            const size_t output_capacity = records == 0 ? 1 : records;
            if (output_capacity > SIZE_MAX / sizeof(struct thalamus_process_uid)) {
                free(processes);
                return EOVERFLOW;
            }
            struct thalamus_process_uid *result =
                malloc(output_capacity * sizeof(struct thalamus_process_uid));
            if (result == NULL) {
                free(processes);
                return ENOMEM;
            }
            size_t result_count = 0;
            for (size_t index = 0; index < records; ++index) {
                pid_t pid = processes[index].kp_proc.p_pid;
                if (pid <= 0) {
                    continue;
                }
                result[result_count].pid = pid;
                result[result_count].uid = processes[index].kp_eproc.e_ucred.cr_uid;
                ++result_count;
            }
            free(processes);
            *entries = result;
            *count = result_count;
            return 0;
        }

        const int error = errno;
        free(processes);
        if (error != ENOMEM) {
            return error;
        }
        if (capacity > SIZE_MAX - headroom) {
            return EOVERFLOW;
        }
        capacity += headroom;
    }
    return EAGAIN;
}

void thalamus_process_uid_snapshot_free(struct thalamus_process_uid *entries) {
    free(entries);
}
