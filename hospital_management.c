/*
 * Hospital Management System - Windows / Visual Studio edition (C)
 *
 * Modules : Patient Records | Appointments | Medical History
 * Storage : binary files (patients.dat, appointments.dat, history.dat)
 *
 * Concurrency & system-level features
 *   1. Logger thread       - producer/consumer queue (semaphore + critical section) -> hms.log
 *   2. Backup thread       - periodically copies the data files into \backup (CopyFile)
 *   3. Reminder thread     - scans for appointments starting within the next hour
 *   4. Shared-data lock    - CRITICAL_SECTION protects every data-file access
 *   5. Graceful shutdown   - manual-reset Event wakes all threads, main joins them
 *   6. Child process       - CreateProcess launches Notepad to show an exported report
 *   7. System information  - PID/TID, CPU count, memory load (Win32 API)
 *
 * Build (Visual Studio): see README notes. Source file must be .c so it compiles as C.
 */

#define _CRT_SECURE_NO_WARNINGS
#include <windows.h>
#include <process.h>      /* _beginthreadex */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stddef.h>
#include <stdarg.h>
#include <time.h>

#define PATIENT_FILE "patients.dat"
#define APPT_FILE    "appointments.dat"
#define HIST_FILE    "history.dat"
#define LOG_FILE     "hms.log"
#define REPORT_FILE  "report.txt"
#define BACKUP_DIR   "backup"

#define BACKUP_INTERVAL_MS    60000   /* auto-backup every 60 s   */
#define REMINDER_INTERVAL_MS  15000   /* reminder scan every 15 s */
#define REMINDER_WINDOW_SEC   3600    /* remind 1 hour ahead      */
#define LOG_QUEUE_SIZE        64
#define LOG_MSG_LEN           192
#define MAX_REMINDED          512

enum { SCHEDULED = 0, COMPLETED = 1, CANCELLED = 2 };

/* NOTE: every record struct starts with `int id` - the data layer relies on it. */
typedef struct {
    int  id;
    char name[50];
    int  age;
    char gender;
    char phone[15];
    char bloodGroup[5];
    char address[80];
} Patient;

typedef struct {
    int  id;
    int  patientId;
    char doctor[40];
    char date[11];      /* YYYY-MM-DD */
    char time[6];       /* HH:MM      */
    char reason[80];
    int  status;
} Appointment;

typedef struct {
    int  id;
    int  patientId;
    char date[11];
    char diagnosis[80];
    char treatment[100];
    char notes[100];
} MedicalRecord;

/* ======================================================================
 *  Globals (shared state)
 * ====================================================================== */

static CRITICAL_SECTION g_dataLock;      /* guards all .dat file access      */
static CRITICAL_SECTION g_logLock;       /* guards the log queue             */
static HANDLE           g_logSem;        /* counts queued log messages       */
static HANDLE           g_stopEvent;     /* signalled on shutdown            */
static HANDLE           g_threads[3];    /* logger, backup, reminder         */
static const char      *g_threadNames[3] = { "Logger", "Auto-backup", "Reminder" };

static char g_logQ[LOG_QUEUE_SIZE][LOG_MSG_LEN];
static int  g_logHead = 0, g_logTail = 0, g_logCount = 0;

static volatile LONG g_backupCount   = 0;
static volatile LONG g_reminderCount = 0;

/* ======================================================================
 *  Logging: producers call logMsg(); the logger thread writes to disk
 * ====================================================================== */

static void logMsg(const char *fmt, ...) {
    char text[LOG_MSG_LEN - 40];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(text, sizeof text, fmt, ap);
    va_end(ap);

    SYSTEMTIME st;
    GetLocalTime(&st);

    EnterCriticalSection(&g_logLock);
    if (g_logCount < LOG_QUEUE_SIZE) {
        snprintf(g_logQ[g_logTail], LOG_MSG_LEN,
                 "[%04d-%02d-%02d %02d:%02d:%02d] [tid %lu] %s",
                 st.wYear, st.wMonth, st.wDay, st.wHour, st.wMinute, st.wSecond,
                 (unsigned long)GetCurrentThreadId(), text);
        g_logTail = (g_logTail + 1) % LOG_QUEUE_SIZE;
        g_logCount++;
        LeaveCriticalSection(&g_logLock);
        ReleaseSemaphore(g_logSem, 1, NULL);      /* wake the logger thread */
    } else {
        LeaveCriticalSection(&g_logLock);         /* queue full: drop message */
    }
}

static int logPop(char *out) {
    int ok = 0;
    EnterCriticalSection(&g_logLock);
    if (g_logCount > 0) {
        strcpy(out, g_logQ[g_logHead]);
        g_logHead = (g_logHead + 1) % LOG_QUEUE_SIZE;
        g_logCount--;
        ok = 1;
    }
    LeaveCriticalSection(&g_logLock);
    return ok;
}

static unsigned __stdcall loggerThread(void *arg) {
    (void)arg;
    HANDLE waitOn[2] = { g_logSem, g_stopEvent };
    char line[LOG_MSG_LEN];
    FILE *fp = fopen(LOG_FILE, "a");
    if (!fp) return 1;

    for (;;) {
        DWORD r = WaitForMultipleObjects(2, waitOn, FALSE, INFINITE);
        if (r == WAIT_OBJECT_0) {
            if (logPop(line)) { fprintf(fp, "%s\n", line); fflush(fp); }
        } else {
            break;                                 /* stop event signalled */
        }
    }
    while (logPop(line)) fprintf(fp, "%s\n", line); /* drain what is left */
    fclose(fp);
    return 0;
}

/* ======================================================================
 *  Data layer - the ONLY code that touches the .dat files.
 *  Each function takes g_dataLock, so UI code and background threads
 *  can never read a half-written file.
 * ====================================================================== */

/* Reads the whole file into a malloc'd array. Caller must free(*out). */
static int dbReadAll(const char *file, size_t recSize, void **out) {
    *out = NULL;
    EnterCriticalSection(&g_dataLock);
    FILE *fp = fopen(file, "rb");
    if (!fp) { LeaveCriticalSection(&g_dataLock); return 0; }

    fseek(fp, 0, SEEK_END);
    long bytes = ftell(fp);
    rewind(fp);
    int n = (int)(bytes / (long)recSize);
    if (n <= 0) { fclose(fp); LeaveCriticalSection(&g_dataLock); return 0; }

    char *buf = (char *)malloc((size_t)n * recSize);
    if (!buf) { fclose(fp); LeaveCriticalSection(&g_dataLock); return 0; }
    n = (int)fread(buf, recSize, (size_t)n, fp);
    fclose(fp);
    LeaveCriticalSection(&g_dataLock);

    *out = buf;
    return n;
}

/* Assigns the next free id (max+1), appends the record, returns the id or -1. */
static int dbAppend(const char *file, void *rec, size_t recSize) {
    int result = -1;
    EnterCriticalSection(&g_dataLock);

    int maxId = 0;
    FILE *fp = fopen(file, "rb");
    if (fp) {
        char tmp[512];
        while (fread(tmp, recSize, 1, fp) == 1) {
            int id; memcpy(&id, tmp, sizeof id);
            if (id > maxId) maxId = id;
        }
        fclose(fp);
    }

    int newId = maxId + 1;
    memcpy(rec, &newId, sizeof newId);

    fp = fopen(file, "ab");
    if (fp) {
        if (fwrite(rec, recSize, 1, fp) == 1) result = newId;
        fclose(fp);
    }
    LeaveCriticalSection(&g_dataLock);
    return result;
}

/* Overwrites the record whose id matches the id stored in `rec`. */
static int dbUpdateById(const char *file, void *rec, size_t recSize) {
    int ok = 0, wantId;
    memcpy(&wantId, rec, sizeof wantId);

    EnterCriticalSection(&g_dataLock);
    FILE *fp = fopen(file, "rb+");
    if (fp) {
        char tmp[512];
        while (fread(tmp, recSize, 1, fp) == 1) {
            int id; memcpy(&id, tmp, sizeof id);
            if (id == wantId) {
                fseek(fp, -(long)recSize, SEEK_CUR);
                ok = (fwrite(rec, recSize, 1, fp) == 1);
                break;
            }
        }
        fclose(fp);
    }
    LeaveCriticalSection(&g_dataLock);
    return ok;
}

/* Removes every record whose int field at `offset` equals `value`. */
static int dbRemoveByInt(const char *file, size_t recSize, size_t offset, int value) {
    int removed = 0;
    EnterCriticalSection(&g_dataLock);
    FILE *in = fopen(file, "rb");
    if (in) {
        FILE *out = fopen("tmp.dat", "wb");
        if (out) {
            char buf[512];
            while (fread(buf, recSize, 1, in) == 1) {
                int v; memcpy(&v, buf + offset, sizeof v);
                if (v == value) removed++;
                else fwrite(buf, recSize, 1, out);
            }
            fclose(out);
            fclose(in);
            remove(file);
            rename("tmp.dat", file);
        } else {
            fclose(in);
        }
    }
    LeaveCriticalSection(&g_dataLock);
    return removed;
}

static int dbFindPatient(int id, Patient *out) {
    Patient *all;
    int n = dbReadAll(PATIENT_FILE, sizeof(Patient), (void **)&all);
    int found = 0;
    for (int i = 0; i < n; i++) {
        if (all[i].id == id) { if (out) *out = all[i]; found = 1; break; }
    }
    free(all);
    return found;
}

/* ======================================================================
 *  Input helpers
 * ====================================================================== */

static void readLine(const char *prompt, char *buf, size_t size) {
    printf("%s", prompt);
    if (!fgets(buf, (int)size, stdin)) { buf[0] = '\0'; return; }
    size_t len = strlen(buf);
    if (len > 0 && buf[len - 1] == '\n') buf[len - 1] = '\0';
    else { int c; while ((c = getchar()) != '\n' && c != EOF) {} }
}

static int readInt(const char *prompt) {
    char buf[32];
    for (;;) {
        readLine(prompt, buf, sizeof buf);
        char *end;
        long v = strtol(buf, &end, 10);
        if (end != buf && *end == '\0') return (int)v;
        printf("  Please enter a valid number.\n");
    }
}

static int validDate(const char *s) {
    int y, m, d;
    if (strlen(s) != 10 || sscanf(s, "%4d-%2d-%2d", &y, &m, &d) != 3) return 0;
    return y >= 1900 && y <= 2100 && m >= 1 && m <= 12 && d >= 1 && d <= 31;
}

static int validTime(const char *s) {
    int h, m;
    if (strlen(s) != 5 || sscanf(s, "%2d:%2d", &h, &m) != 2) return 0;
    return h >= 0 && h <= 23 && m >= 0 && m <= 59;
}

static void readDate(const char *prompt, char *out) {
    for (;;) { readLine(prompt, out, 11); if (validDate(out)) return; printf("  Use format YYYY-MM-DD.\n"); }
}

static void readTime(const char *prompt, char *out) {
    for (;;) { readLine(prompt, out, 6); if (validTime(out)) return; printf("  Use 24-hour format HH:MM.\n"); }
}

/* ======================================================================
 *  Patients
 * ====================================================================== */

static void printPatient(const Patient *p) {
    printf("  ID: %d | %s | Age: %d | Gender: %c | Phone: %s | Blood: %s\n",
           p->id, p->name, p->age, p->gender, p->phone, p->bloodGroup);
    printf("  Address: %s\n", p->address);
}

static void addPatient(void) {
    Patient p;
    memset(&p, 0, sizeof p);
    readLine("Name: ", p.name, sizeof p.name);
    if (p.name[0] == '\0') { printf("Name cannot be empty.\n"); return; }
    do { p.age = readInt("Age: "); } while (p.age < 0 || p.age > 130);

    char g[4];
    do {
        readLine("Gender (M/F/O): ", g, sizeof g);
        if (g[0] >= 'a' && g[0] <= 'z') g[0] -= 32;
    } while (g[0] != 'M' && g[0] != 'F' && g[0] != 'O');
    p.gender = g[0];

    readLine("Phone: ", p.phone, sizeof p.phone);
    readLine("Blood group (e.g. O+): ", p.bloodGroup, sizeof p.bloodGroup);
    readLine("Address: ", p.address, sizeof p.address);

    int id = dbAppend(PATIENT_FILE, &p, sizeof p);
    if (id < 0) { printf("Could not save patient.\n"); logMsg("ERROR saving patient"); return; }
    printf("Patient registered with ID %d.\n", id);
    logMsg("Patient registered: id=%d name=%s", id, p.name);
}

static void listPatients(void) {
    Patient *all;
    int n = dbReadAll(PATIENT_FILE, sizeof(Patient), (void **)&all);
    if (n == 0) { printf("No patients registered yet.\n"); return; }
    printf("\n--- All Patients (%d) ---\n", n);
    for (int i = 0; i < n; i++) printPatient(&all[i]);
    free(all);
}

static void searchPatient(void) {
    char key[50];
    readLine("Enter patient ID or part of name: ", key, sizeof key);
    char *end;
    long id = strtol(key, &end, 10);
    int byId = (end != key && *end == '\0');

    Patient *all;
    int n = dbReadAll(PATIENT_FILE, sizeof(Patient), (void **)&all);
    int found = 0;
    for (int i = 0; i < n; i++) {
        if ((byId && all[i].id == id) || (!byId && key[0] && strstr(all[i].name, key))) {
            printPatient(&all[i]);
            found++;
        }
    }
    free(all);
    if (!found) printf("No matching patient found.\n");
}

static void updatePatient(void) {
    int id = readInt("Patient ID to update: ");
    Patient p;
    if (!dbFindPatient(id, &p)) { printf("Patient not found.\n"); return; }

    printf("Leave a field blank to keep the current value.\nCurrent:\n");
    printPatient(&p);

    char buf[100];
    readLine("New name: ", buf, sizeof p.name);          if (buf[0]) strcpy(p.name, buf);
    readLine("New age: ", buf, sizeof buf);
    if (buf[0]) { int a = atoi(buf); if (a >= 0 && a <= 130) p.age = a; }
    readLine("New phone: ", buf, sizeof p.phone);        if (buf[0]) strcpy(p.phone, buf);
    readLine("New blood group: ", buf, sizeof p.bloodGroup); if (buf[0]) strcpy(p.bloodGroup, buf);
    readLine("New address: ", buf, sizeof p.address);    if (buf[0]) strcpy(p.address, buf);

    if (dbUpdateById(PATIENT_FILE, &p, sizeof p)) {
        printf("Patient updated.\n");
        logMsg("Patient updated: id=%d", id);
    } else {
        printf("Update failed.\n");
    }
}

static void deletePatient(void) {
    int id = readInt("Patient ID to delete: ");
    if (!dbFindPatient(id, NULL)) { printf("Patient not found.\n"); return; }
    char c[8];
    readLine("This also deletes their appointments and history. Continue? (y/n): ", c, sizeof c);
    if (c[0] != 'y' && c[0] != 'Y') { printf("Cancelled.\n"); return; }

    dbRemoveByInt(PATIENT_FILE, sizeof(Patient), offsetof(Patient, id), id);
    int a = dbRemoveByInt(APPT_FILE, sizeof(Appointment), offsetof(Appointment, patientId), id);
    int h = dbRemoveByInt(HIST_FILE, sizeof(MedicalRecord), offsetof(MedicalRecord, patientId), id);
    printf("Patient deleted (%d appointments, %d history records removed).\n", a, h);
    logMsg("Patient deleted: id=%d (appts=%d, history=%d)", id, a, h);
}

/* ======================================================================
 *  Appointments
 * ====================================================================== */

static const char *statusText(int s) {
    return s == SCHEDULED ? "Scheduled" : s == COMPLETED ? "Completed" : "Cancelled";
}

static void printAppt(const Appointment *a) {
    printf("  Appt #%d | Patient %d | Dr. %s | %s %s | %s | %s\n",
           a->id, a->patientId, a->doctor, a->date, a->time, a->reason, statusText(a->status));
}

static int slotTaken(const char *doctor, const char *date, const char *time_) {
    Appointment *all;
    int n = dbReadAll(APPT_FILE, sizeof(Appointment), (void **)&all);
    int taken = 0;
    for (int i = 0; i < n; i++) {
        if (all[i].status == SCHEDULED && strcmp(all[i].doctor, doctor) == 0 &&
            strcmp(all[i].date, date) == 0 && strcmp(all[i].time, time_) == 0) { taken = 1; break; }
    }
    free(all);
    return taken;
}

static void bookAppointment(void) {
    Appointment a;
    memset(&a, 0, sizeof a);
    a.patientId = readInt("Patient ID: ");
    Patient p;
    if (!dbFindPatient(a.patientId, &p)) { printf("Patient not found. Register them first.\n"); return; }
    printf("Booking for: %s\n", p.name);

    readLine("Doctor name: ", a.doctor, sizeof a.doctor);
    readDate("Date (YYYY-MM-DD): ", a.date);
    readTime("Time (HH:MM): ", a.time);
    if (slotTaken(a.doctor, a.date, a.time)) {
        printf("That doctor already has an appointment at that time. Choose another slot.\n");
        return;
    }
    readLine("Reason for visit: ", a.reason, sizeof a.reason);
    a.status = SCHEDULED;

    int id = dbAppend(APPT_FILE, &a, sizeof a);
    if (id < 0) { printf("Could not save appointment.\n"); return; }
    printf("Appointment booked. ID: %d\n", id);
    logMsg("Appointment booked: id=%d patient=%d doctor=%s %s %s", id, a.patientId, a.doctor, a.date, a.time);
}

static void listAppointments(int patientId) {            /* 0 = all */
    Appointment *all;
    int n = dbReadAll(APPT_FILE, sizeof(Appointment), (void **)&all);
    int shown = 0;
    for (int i = 0; i < n; i++) {
        if (patientId == 0 || all[i].patientId == patientId) { printAppt(&all[i]); shown++; }
    }
    free(all);
    if (!shown) printf("No appointments found.\n");
}

static void changeApptStatus(int newStatus) {
    int id = readInt("Appointment ID: ");
    Appointment *all;
    int n = dbReadAll(APPT_FILE, sizeof(Appointment), (void **)&all);
    for (int i = 0; i < n; i++) {
        if (all[i].id != id) continue;
        if (all[i].status != SCHEDULED) {
            printf("Only scheduled appointments can be changed (this one is %s).\n", statusText(all[i].status));
        } else {
            all[i].status = newStatus;
            if (dbUpdateById(APPT_FILE, &all[i], sizeof(Appointment))) {
                printf("Appointment marked %s.\n", statusText(newStatus));
                logMsg("Appointment %d -> %s", id, statusText(newStatus));
            }
        }
        free(all);
        return;
    }
    free(all);
    printf("Appointment not found.\n");
}

/* ======================================================================
 *  Medical history
 * ====================================================================== */

static void addRecord(void) {
    MedicalRecord r;
    memset(&r, 0, sizeof r);
    r.patientId = readInt("Patient ID: ");
    Patient p;
    if (!dbFindPatient(r.patientId, &p)) { printf("Patient not found.\n"); return; }
    printf("Adding record for: %s\n", p.name);

    readDate("Visit date (YYYY-MM-DD): ", r.date);
    readLine("Diagnosis: ", r.diagnosis, sizeof r.diagnosis);
    readLine("Treatment / prescription: ", r.treatment, sizeof r.treatment);
    readLine("Notes: ", r.notes, sizeof r.notes);

    int id = dbAppend(HIST_FILE, &r, sizeof r);
    if (id < 0) { printf("Could not save record.\n"); return; }
    printf("Medical record saved. ID: %d\n", id);
    logMsg("Medical record added: id=%d patient=%d", id, r.patientId);
}

static void viewHistory(void) {
    int pid = readInt("Patient ID: ");
    Patient p;
    if (!dbFindPatient(pid, &p)) { printf("Patient not found.\n"); return; }
    printf("\n--- Medical History: %s (ID %d) ---\n", p.name, p.id);

    MedicalRecord *all;
    int n = dbReadAll(HIST_FILE, sizeof(MedicalRecord), (void **)&all);
    int shown = 0;
    for (int i = 0; i < n; i++) {
        if (all[i].patientId != pid) continue;
        printf("  [%s] Record #%d\n    Diagnosis: %s\n    Treatment: %s\n    Notes: %s\n",
               all[i].date, all[i].id, all[i].diagnosis, all[i].treatment, all[i].notes);
        shown++;
    }
    free(all);
    if (!shown) printf("No history recorded for this patient.\n");
}

/* ======================================================================
 *  Background workers
 * ====================================================================== */

/* ---- Backup ---- */

static int doBackup(void) {
    const char *files[] = { PATIENT_FILE, APPT_FILE, HIST_FILE };
    SYSTEMTIME st;
    GetLocalTime(&st);
    CreateDirectoryA(BACKUP_DIR, NULL);              /* ok if it already exists */

    int copied = 0;
    EnterCriticalSection(&g_dataLock);               /* no writer can interfere */
    for (int i = 0; i < 3; i++) {
        char dest[160];
        snprintf(dest, sizeof dest, BACKUP_DIR "\\%s.%04d%02d%02d_%02d%02d%02d.bak",
                 files[i], st.wYear, st.wMonth, st.wDay, st.wHour, st.wMinute, st.wSecond);
        if (CopyFileA(files[i], dest, FALSE)) copied++;
    }
    LeaveCriticalSection(&g_dataLock);

    if (copied) {
        InterlockedIncrement(&g_backupCount);
        logMsg("Backup completed (%d file(s))", copied);
    }
    return copied;
}

static unsigned __stdcall backupThread(void *arg) {
    (void)arg;
    /* Sleeping on the stop event = interruptible sleep: shutdown never waits a full interval. */
    while (WaitForSingleObject(g_stopEvent, BACKUP_INTERVAL_MS) == WAIT_TIMEOUT) {
        doBackup();
    }
    return 0;
}

/* ---- Reminders ---- */

static time_t apptTime(const Appointment *a) {
    struct tm t;
    int y, m, d, h, mi;
    if (sscanf(a->date, "%d-%d-%d", &y, &m, &d) != 3 || sscanf(a->time, "%d:%d", &h, &mi) != 2)
        return (time_t)-1;
    memset(&t, 0, sizeof t);
    t.tm_year = y - 1900; t.tm_mon = m - 1; t.tm_mday = d;
    t.tm_hour = h; t.tm_min = mi; t.tm_isdst = -1;
    return mktime(&t);
}

static unsigned __stdcall reminderThread(void *arg) {
    (void)arg;
    int reminded[MAX_REMINDED];                      /* private to this thread - no lock needed */
    int remindedCount = 0;

    do {
        Appointment *all;
        int n = dbReadAll(APPT_FILE, sizeof(Appointment), (void **)&all);
        time_t now = time(NULL);

        for (int i = 0; i < n; i++) {
            if (all[i].status != SCHEDULED) continue;

            int seen = 0;
            for (int k = 0; k < remindedCount; k++) if (reminded[k] == all[i].id) { seen = 1; break; }
            if (seen) continue;

            time_t when = apptTime(&all[i]);
            if (when == (time_t)-1) continue;
            double diff = difftime(when, now);
            if (diff >= 0 && diff <= REMINDER_WINDOW_SEC) {
                Patient p;
                const char *name = dbFindPatient(all[i].patientId, &p) ? p.name : "unknown";
                printf("\n  *** REMINDER: %s has an appointment with Dr. %s at %s %s (in %d min) ***\n",
                       name, all[i].doctor, all[i].date, all[i].time, (int)(diff / 60));
                logMsg("Reminder shown for appointment %d", all[i].id);
                InterlockedIncrement(&g_reminderCount);
                if (remindedCount < MAX_REMINDED) reminded[remindedCount++] = all[i].id;
            }
        }
        free(all);
    } while (WaitForSingleObject(g_stopEvent, REMINDER_INTERVAL_MS) == WAIT_TIMEOUT);

    return 0;
}

static void startBackground(void) {
    InitializeCriticalSection(&g_dataLock);
    InitializeCriticalSection(&g_logLock);
    g_stopEvent = CreateEvent(NULL, TRUE, FALSE, NULL);          /* manual-reset */
    g_logSem    = CreateSemaphore(NULL, 0, LOG_QUEUE_SIZE, NULL);

    g_threads[0] = (HANDLE)_beginthreadex(NULL, 0, loggerThread,   NULL, 0, NULL);
    g_threads[1] = (HANDLE)_beginthreadex(NULL, 0, backupThread,   NULL, 0, NULL);
    g_threads[2] = (HANDLE)_beginthreadex(NULL, 0, reminderThread, NULL, 0, NULL);
    logMsg("System started. Background threads launched.");
}

static void stopBackground(void) {
    doBackup();                                       /* final backup on exit */
    logMsg("System shutting down.");
    SetEvent(g_stopEvent);                            /* wake every thread */
    WaitForMultipleObjects(3, g_threads, TRUE, 5000); /* join */
    for (int i = 0; i < 3; i++) if (g_threads[i]) CloseHandle(g_threads[i]);
    CloseHandle(g_stopEvent);
    CloseHandle(g_logSem);
    DeleteCriticalSection(&g_dataLock);
    DeleteCriticalSection(&g_logLock);
}

/* ======================================================================
 *  System tools: report + child process, system info, log viewer
 * ====================================================================== */

static void exportReportAndOpen(void) {
    Patient       *pts;  int np = dbReadAll(PATIENT_FILE, sizeof(Patient),       (void **)&pts);
    Appointment   *aps;  int na = dbReadAll(APPT_FILE,    sizeof(Appointment),   (void **)&aps);
    MedicalRecord *recs; int nr = dbReadAll(HIST_FILE,    sizeof(MedicalRecord), (void **)&recs);

    int counts[3] = { 0, 0, 0 };
    for (int i = 0; i < na; i++) if (aps[i].status >= 0 && aps[i].status <= 2) counts[aps[i].status]++;

    FILE *fp = fopen(REPORT_FILE, "w");
    if (!fp) { printf("Cannot create report file.\n"); free(pts); free(aps); free(recs); return; }

    SYSTEMTIME st;
    GetLocalTime(&st);
    fprintf(fp, "HOSPITAL MANAGEMENT SYSTEM - SUMMARY REPORT\n");
    fprintf(fp, "Generated: %04d-%02d-%02d %02d:%02d\n\n", st.wYear, st.wMonth, st.wDay, st.wHour, st.wMinute);
    fprintf(fp, "Registered patients      : %d\n", np);
    fprintf(fp, "Appointments (total)     : %d\n", na);
    fprintf(fp, "  Scheduled              : %d\n", counts[SCHEDULED]);
    fprintf(fp, "  Completed              : %d\n", counts[COMPLETED]);
    fprintf(fp, "  Cancelled              : %d\n", counts[CANCELLED]);
    fprintf(fp, "Medical history records  : %d\n", nr);
    fprintf(fp, "Backups taken this session: %ld\n", (long)g_backupCount);
    fclose(fp);
    free(pts); free(aps); free(recs);

    printf("Report written to %s. Launching Notepad as a child process...\n", REPORT_FILE);

    STARTUPINFOA si;
    PROCESS_INFORMATION pi;
    ZeroMemory(&si, sizeof si);
    ZeroMemory(&pi, sizeof pi);
    si.cb = sizeof si;
    char cmd[] = "notepad.exe " REPORT_FILE;           /* must be writable */

    if (CreateProcessA(NULL, cmd, NULL, NULL, FALSE, 0, NULL, NULL, &si, &pi)) {
        logMsg("Launched Notepad (child pid %lu)", (unsigned long)pi.dwProcessId);
        printf("Notepad started (PID %lu).\n", (unsigned long)pi.dwProcessId);
        CloseHandle(pi.hThread);
        CloseHandle(pi.hProcess);
    } else {
        printf("Could not launch Notepad (error %lu).\n", (unsigned long)GetLastError());
    }
}

static void showSystemInfo(void) {
    SYSTEM_INFO si;
    MEMORYSTATUSEX ms;
    GetSystemInfo(&si);
    ms.dwLength = sizeof ms;
    GlobalMemoryStatusEx(&ms);

    printf("\n--- System / Process Information ---\n");
    printf("  Process ID        : %lu\n", (unsigned long)GetCurrentProcessId());
    printf("  Main thread ID    : %lu\n", (unsigned long)GetCurrentThreadId());
    printf("  Logical CPUs      : %lu\n", (unsigned long)si.dwNumberOfProcessors);
    printf("  Memory in use     : %lu%% of %llu MB\n",
           (unsigned long)ms.dwMemoryLoad, (unsigned long long)(ms.ullTotalPhys / (1024 * 1024)));
    printf("  Backups this run  : %ld\n", (long)g_backupCount);
    printf("  Reminders shown   : %ld\n", (long)g_reminderCount);
    printf("  Background threads:\n");
    for (int i = 0; i < 3; i++) {
        int running = g_threads[i] && WaitForSingleObject(g_threads[i], 0) == WAIT_TIMEOUT;
        printf("    - %-12s : %s\n", g_threadNames[i], running ? "running" : "stopped");
    }
}

static void viewLog(void) {
    FILE *fp = fopen(LOG_FILE, "r");
    if (!fp) { printf("No log yet.\n"); return; }
    enum { KEEP = 20 };
    char lines[KEEP][LOG_MSG_LEN];
    int total = 0;
    while (fgets(lines[total % KEEP], LOG_MSG_LEN, fp)) total++;
    fclose(fp);
    printf("\n--- Last %d log entries ---\n", total < KEEP ? total : KEEP);
    for (int i = (total > KEEP ? total - KEEP : 0); i < total; i++) printf("%s", lines[i % KEEP]);
}

/* ======================================================================
 *  Menus
 * ====================================================================== */

static void patientMenu(void) {
    for (;;) {
        printf("\n== Patient Records ==\n1. Register patient\n2. View all patients\n"
               "3. Search patient\n4. Update patient\n5. Delete patient\n0. Back\n");
        switch (readInt("Choice: ")) {
            case 1: addPatient(); break;
            case 2: listPatients(); break;
            case 3: searchPatient(); break;
            case 4: updatePatient(); break;
            case 5: deletePatient(); break;
            case 0: return;
            default: printf("Invalid choice.\n");
        }
    }
}

static void appointmentMenu(void) {
    for (;;) {
        printf("\n== Appointments ==\n1. Book appointment\n2. View all appointments\n"
               "3. View a patient's appointments\n4. Mark completed\n5. Cancel appointment\n0. Back\n");
        switch (readInt("Choice: ")) {
            case 1: bookAppointment(); break;
            case 2: listAppointments(0); break;
            case 3: listAppointments(readInt("Patient ID: ")); break;
            case 4: changeApptStatus(COMPLETED); break;
            case 5: changeApptStatus(CANCELLED); break;
            case 0: return;
            default: printf("Invalid choice.\n");
        }
    }
}

static void historyMenu(void) {
    for (;;) {
        printf("\n== Medical History ==\n1. Add medical record\n2. View patient history\n0. Back\n");
        switch (readInt("Choice: ")) {
            case 1: addRecord(); break;
            case 2: viewHistory(); break;
            case 0: return;
            default: printf("Invalid choice.\n");
        }
    }
}

static void systemMenu(void) {
    for (;;) {
        printf("\n== System Tools ==\n1. Backup now\n2. Export report & open in Notepad\n"
               "3. System / thread information\n4. View activity log\n0. Back\n");
        switch (readInt("Choice: ")) {
            case 1: printf(doBackup() ? "Backup completed.\n" : "Nothing to back up yet.\n"); break;
            case 2: exportReportAndOpen(); break;
            case 3: showSystemInfo(); break;
            case 4: viewLog(); break;
            case 0: return;
            default: printf("Invalid choice.\n");
        }
    }
}

int main(void) {
    startBackground();

    for (;;) {
        printf("\n=========================================\n"
               "      HOSPITAL MANAGEMENT SYSTEM\n"
               "=========================================\n"
               "1. Patient Records\n2. Appointments\n3. Medical History\n4. System Tools\n0. Exit\n");
        switch (readInt("Choice: ")) {
            case 1: patientMenu(); break;
            case 2: appointmentMenu(); break;
            case 3: historyMenu(); break;
            case 4: systemMenu(); break;
            case 0:
                stopBackground();
                printf("Goodbye.\n");
                return 0;
            default: printf("Invalid choice.\n");
        }
    }
}
