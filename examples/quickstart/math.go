package main

func squareNumber(n int) int {
	return n * n
}

func addNumbers(numbers []int) int {
	total := 0

	for _, n := range numbers {
		total += n
	}

	return total
}
