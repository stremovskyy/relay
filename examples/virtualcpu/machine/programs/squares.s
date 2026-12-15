.text
.globl _start
_start:
    li  t0, 5
    li  t1, 12
    mul t2, t0, t0
    mul t3, t1, t1
    add a0, t2, t3
    ebreak
