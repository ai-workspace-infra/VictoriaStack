#define _POSIX_C_SOURCE 200809L
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

const char *VersionS3fsCredential(bool detail) {
    (void)detail;
    return "sit-victoria-archive-sts-v1";
}

bool UpdateS3fsCredential(char **id, char **secret, char **token,
                          long long *expiry, char **error) {
    FILE *pipe = popen("/usr/local/libexec/victoria-archive-sts", "r");
    char *values[4] = {0};
    bool ok = pipe != NULL;
    if (pipe) {
        for (int i = 0; i < 4; i++) {
            size_t cap = 0;
            ssize_t len = getline(&values[i], &cap, pipe);
            if (len < 2 || len > 16384 || values[i][len-1] != '\n') {
                ok = false;
                break;
            }
            values[i][len-1] = 0;
        }
        if (pclose(pipe) != 0) ok = false;
    }
    if (ok) {
        char *end;
        long long deadline = strtoll(values[3], &end, 10);
        if (deadline > 0 && *end == 0) {
            *id = values[0];
            *secret = values[1];
            *token = values[2];
            *expiry = deadline;
            free(values[3]);
            return true;
        }
    }
    for (int i = 0; i < 4; i++) free(values[i]);
    *error = strdup("archive STS refresh failed");
    return false;
}
