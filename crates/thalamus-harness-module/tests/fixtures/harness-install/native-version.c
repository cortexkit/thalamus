#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

int main(int argc, char **argv) {
    char cwd[4096];
    const char *home = getenv("HOME");
    const char *tmp = getenv("TMPDIR");
    if (argc != 2 || strcmp(argv[1], "--version") || getchar() != EOF ||
        getenv("USER") || !home || !tmp || strcmp(home, tmp) ||
        !getcwd(cwd, sizeof cwd) || strcmp(home, cwd)) {
        return 2;
    }
    fputs("discard this stderr\n", stderr);
    puts(PROBE_OUTPUT);
    return 0;
}
