/* The virtual CPU fetches from ROM and addresses data through its RAM port.
   Reserve 0x200..0x3ff for static data and a downward-growing stack. */
MEMORY {
  ROM (rx)  : ORIGIN = 0,     LENGTH = 512
  RAM (rw)  : ORIGIN = 0x200, LENGTH = 512
}
SECTIONS {
  .text : { *(.text .text.*) } > ROM
  .data : {
    *(.rodata .rodata.* .srodata .srodata.*)
    *(.data .data.* .sdata .sdata.*)
    *(.bss .bss.* .sbss .sbss.* COMMON)
  } > RAM
  /DISCARD/ : { *(.riscv.attributes .comment .note.GNU-stack) }
}
PROVIDE(_start = 0);
ENTRY(_start)
