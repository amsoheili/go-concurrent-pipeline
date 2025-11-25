package main

import "fmt"

func main() {
	genFilterChan := make(chan int)
	go generate(genFilterChan)

	filterTransformChan := make(chan int)
	go filter(genFilterChan, filterTransformChan)

	transformAggregateChan := make(chan int)
	go transform(filterTransformChan, transformAggregateChan)

	aggregatedData := []int{}
	aggChan := make(chan []int)
	go aggregate(transformAggregateChan, aggregatedData, aggChan)

	for v := range aggChan {
		fmt.Println("result: ", v)
	}
}

func generate(c chan<- int) {
	for i := 0; i < 10; i++ {
		fmt.Println("adding ", i, " to pipeline")
		c <- i
	}
	close(c)
}

func filter(input <-chan int, output chan<- int) {
	for v := range input {
		fmt.Println("filtering ", v)
		if v > 4 {
			output <- v
		}
	}
	close(output)
}

func transform(input <-chan int, output chan<- int) {
	for v := range input {
		fmt.Println("transforming ", v, " into ", v+2)
		output <- v + 2
	}
	close(output)
}

func aggregate(input <-chan int, aggArr []int, output chan<- []int) {
	for v := range input {
		fmt.Println("aggregating ", v)
		aggArr = append(aggArr, v)
	}
	output <- aggArr
	close(output)
}
