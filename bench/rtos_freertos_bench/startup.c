#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <sys/stat.h>

extern uint32_t _estack;
extern uint32_t _sidata;
extern uint32_t _sdata;
extern uint32_t _edata;
extern uint32_t _sbss;
extern uint32_t _ebss;
extern char _end;

extern void __libc_init_array(void);
extern int main(void);

void Reset_Handler(void);
void Default_Handler(void);
void HardFault_Handler(void);
extern void SVC_Handler(void);
extern void PendSV_Handler(void);
extern void SysTick_Handler(void);
void IRQ0_Handler(void) __attribute__((weak, alias("Default_Handler")));

/* MPS2-AN385 CMSDK UART0 registers */
#define UART0_BASE    0x40004000UL
#define UART0_DATA    (*(volatile uint32_t*)(UART0_BASE + 0x00UL))
#define UART0_STATE   (*(volatile uint32_t*)(UART0_BASE + 0x04UL))
#define UART0_CTRL    (*(volatile uint32_t*)(UART0_BASE + 0x08UL))
#define UART0_BAUDDIV (*(volatile uint32_t*)(UART0_BASE + 0x10UL))

static void uart0_init(void) {
  UART0_BAUDDIV = 16U;
  UART0_CTRL = 0x01U; /* TX enable */
}

static void uart0_putc(char c) {
  while ((UART0_STATE & 0x01U) != 0U) {
  }
  UART0_DATA = (uint32_t)(unsigned char)c;
}

static void uart0_puts(const char* s) {
  while (*s != '\0') {
    uart0_putc(*s++);
  }
}

void FreeRtosAssertFailed(const char* file, int line) {
  uart0_puts("\n[FREERTOS_ASSERT_FAILED] ");
  uart0_puts(file ? file : "?");
  uart0_puts(":");
  char buf[16];
  int n = 0;
  int v = line;
  if (v <= 0) {
    buf[n++] = '0';
  } else {
    char tmp[16];
    int k = 0;
    while (v > 0 && k < 15) {
      tmp[k++] = (char)('0' + (v % 10));
      v /= 10;
    }
    while (k > 0) buf[n++] = tmp[--k];
  }
  buf[n] = '\0';
  uart0_puts(buf);
  uart0_puts("\n");
  for (;;) {
    __asm__ volatile("wfi");
  }
}

void HardFault_Handler(void) {
  uart0_puts("\n[HARDFAULT]\n");
  for (;;) {
    __asm__ volatile("wfi");
  }
}

void Default_Handler(void) {
  uart0_puts("\n[UNHANDLED_IRQ]\n");
  for (;;) {
    __asm__ volatile("wfi");
  }
}

void Reset_Handler(void) {
  uint32_t* src = &_sidata;
  uint32_t* dst = &_sdata;
  while (dst < &_edata) {
    *dst++ = *src++;
  }
  dst = &_sbss;
  while (dst < &_ebss) {
    *dst++ = 0U;
  }

  uart0_init();
  __libc_init_array();
  (void)main();
  for (;;) {
    __asm__ volatile("wfi");
  }
}

__attribute__((section(".isr_vector"), used))
const uintptr_t g_pfnVectors[] = {
    (uintptr_t)&_estack,
    (uintptr_t)Reset_Handler,
    (uintptr_t)Default_Handler,  /* NMI */
    (uintptr_t)HardFault_Handler,
    (uintptr_t)Default_Handler,  /* MemManage */
    (uintptr_t)Default_Handler,  /* BusFault */
    (uintptr_t)Default_Handler,  /* UsageFault */
    0, 0, 0, 0,
    (uintptr_t)SVC_Handler,
    (uintptr_t)Default_Handler,  /* DebugMon */
    0,
    (uintptr_t)PendSV_Handler,
    (uintptr_t)SysTick_Handler,
    (uintptr_t)IRQ0_Handler,     /* External IRQ #0 (NVIC STIR test) */
};

/* Minimal newlib syscalls */
static char* g_heap_end = &_end;

void* _sbrk(int incr) {
  char* prev = g_heap_end;
  char* next = g_heap_end + incr;
  if (next >= (char*)0x203E0000UL) {
    errno = ENOMEM;
    return (void*)-1;
  }
  g_heap_end = next;
  return (void*)prev;
}

int _write(int fd, const char* ptr, int len) {
  (void)fd;
  for (int i = 0; i < len; ++i) {
    uart0_putc(ptr[i]);
  }
  return len;
}

int _read(int fd, char* ptr, int len) { (void)fd; (void)ptr; (void)len; return 0; }
int _close(int fd) { (void)fd; return -1; }
int _lseek(int fd, int ptr, int dir) { (void)fd; (void)ptr; (void)dir; return 0; }
int _fstat(int fd, struct stat* st) { (void)fd; st->st_mode = S_IFCHR; return 0; }
int _isatty(int fd) { (void)fd; return 1; }
int _kill(int pid, int sig) { (void)pid; (void)sig; errno = EINVAL; return -1; }
int _getpid(void) { return 1; }
void _exit(int status) {
  (void)status;
  uart0_puts("\n[_exit]\n");
  for (;;) {
    __asm__ volatile("wfi");
  }
}

/* FreeRTOS static idle task memory callbacks */
#include <FreeRTOS.h>
#include <task.h>

static StaticTask_t g_idle_tcb;
static StackType_t g_idle_stack[configMINIMAL_STACK_SIZE];

void vApplicationGetIdleTaskMemory(StaticTask_t** ppxIdleTaskTCBBuffer,
                                   StackType_t** ppxIdleTaskStackBuffer,
                                   uint32_t* pulIdleTaskStackSize) {
  *ppxIdleTaskTCBBuffer = &g_idle_tcb;
  *ppxIdleTaskStackBuffer = g_idle_stack;
  *pulIdleTaskStackSize = configMINIMAL_STACK_SIZE;
}
