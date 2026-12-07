#ifndef MPS2_CM3_H
#define MPS2_CM3_H

#ifdef __cplusplus
extern "C" {
#endif

typedef enum IRQn {
  NonMaskableInt_IRQn = -14,
  HardFault_IRQn = -13,
  MemoryManagement_IRQn = -12,
  BusFault_IRQn = -11,
  UsageFault_IRQn = -10,
  SVCall_IRQn = -5,
  DebugMonitor_IRQn = -4,
  PendSV_IRQn = -2,
  SysTick_IRQn = -1,
  UART0RX_IRQn = 0
} IRQn_Type;

#define __CM3_REV 0x0201U
#define __MPU_PRESENT 0U
#define __NVIC_PRIO_BITS 3U
#define __Vendor_SysTickConfig 0U

#include <core_cm3.h>

extern uint32_t SystemCoreClock;

#ifdef __cplusplus
}
#endif

#endif /* MPS2_CM3_H */
