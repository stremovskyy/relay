.data
values: .word 25, 144
.text
.globl _start
_start:
    la   t0, values
    li   t1, 2
    li   a0, 0
loop:
    lw   t2, 0(t0)
    add  a0, a0, t2
    addi t0, t0, 4
    addi t1, t1, -1
    bnez t1, loop
    ebreak
