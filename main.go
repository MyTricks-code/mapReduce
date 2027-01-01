package main

import (
	"fmt"
	"hash/fnv"
	"regexp"
	"sort"
	"strings"
	"sync"
)

// R buckets
// K -top k most frequent words
// Overall order: MapFunc(per doc result on global kv)-> createBucket,group,reduce,combine (1time on global kv array)


//regex check to filter out non char values
var nonAlnum = regexp.MustCompile(`[^a-zA-Z0-9\s]+`)
type keyValue struct{
	key string
	value int
}

// Job of map func is to take a key and a value and fore each key break the value down to word count 1
// eg: (doc1d, good morning)->[(good,1) (morning, 1)]
// key is the docid and value is the actual content inside docid
// bucketsIn= key value array channel as input for createBuckets
func MapFunc(key string, value string, wg *sync.WaitGroup,  bucketsIn chan<-[]keyValue){
	var kv []keyValue
	defer wg.Done()

	value = strings.ToLower(nonAlnum.ReplaceAllString(value, " "))
	crt:=""
	for i := 0; i < len(value); i++ {
		if value[i] == ' ' {
			if crt != "" {
				kv = append(kv, keyValue{key: crt, value: 1})
				crt = ""
			}
		} else {
			crt += string(value[i])
		}
	}
	if crt != "" {
		kv = append(kv, keyValue{key: crt, value: 1})
	}
	bucketsIn<-kv
}

// helper function for hashing uses fnv to generate deterministic int value
func hashKey(key string, r int) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32()) % r
}

//r=no of buckets/partitions kv=slice of key values that are passed down by mapFunc
// the job of this function is to put similar words through out the doc into same bucket
// eg: [(good,1) (morning,1) (good,1) (night,1)] k=3
// output [(good,1) (good,1)] [(morning,1)] [(night,1)]
//it will take input from bucketsIn and then send the output to bucketsOut
func createBuckets(r int, bucketsIn <-chan []keyValue, bucketsOut chan<- [][]keyValue){
	for kv:= range(bucketsIn){
		buckets:=make([][]keyValue, r)
		for _, pair := range kv {
			idx := hashKey(pair.key, r)
			buckets[idx] = append(buckets[idx], pair)
		}
		bucketsOut<-buckets
	}
	close(bucketsOut)
}

// it works after buckets are created
// its job is to group each value inside each buckets
// input: [(good,1) (good,1)] [(morning,1)] [(night,1)]
// output [(good,1,1)] [(morning,1)] [(night,1)]
// it will take input as bucketsOut and then group them and send over groupsOut
func Group(bucketsOut <-chan [][]keyValue, groups chan<-[]map[string][]int){
	for b:= range(bucketsOut){
		finalGroup:=make([]map[string][]int, len(b))
		for i:=range(b){
			grouped := make(map[string][]int)
			for j:=range(b[i]){
				pair:=b[i][j]
				grouped[pair.key] = append(grouped[pair.key], pair.value)
			}
			finalGroup[i]=grouped
		}
		groups<-finalGroup
	}
	close(groups)
}

// this is the customised func 
// the user decides what how to reduce value in group. here addition
// eg (good,1,1)-> (good,2)
func ReduceFunc(key string, value []int, wg *sync.WaitGroup) keyValue{
	sum:=0;
	defer wg.Done()
	for i:=range(len(value)){
		sum+=value[i]
	}
	return keyValue{key: key, value: sum}
}

// this is the reducer func its take a customer reducer func to give user
// total reduce control. its job is to reduce output of all group to a single map of key,final result
// takes input from groups channel apply reducer and return final map
type Reducer func(key string, value []int, wg *sync.WaitGroup) keyValue
func Collector(reduce Reducer, groups <-chan []map[string][]int, res chan<- map[string]int, mu *sync.Mutex) {
	defer close(res)
	out := make(map[string]int)
	for fg := range groups {
		// reduce operation over every bucket
		var wg sync.WaitGroup
		for _, m := range fg {
				for k, v := range m {
				wg.Add(1)
				go func(k string, v []int, wg *sync.WaitGroup){
					combined := reduce(k, v, wg)
					mu.Lock()
					out[k] += combined.value
					mu.Unlock()
				}(k,v,&wg)		
			}
		}
		wg.Wait()
	}
	res <- out
}


func main(){
	docs := map[string]string{
		"doc1": "Go, go, go! Concurrency is not parallelism; threads and RPCs fail.",
		"doc2": "RPCs fail, retries duplicate work, and partitions split the map.",
		"doc3": "Map, reduce, partition, reduce! Deterministic keys keep tests sane.",
	}

	bucketsIn:=make(chan []keyValue)
	go func(){
		defer close(bucketsIn)
		var wg sync.WaitGroup
		for docid,doc:=range(docs){
		wg.Add(1)
			go func(docid string, doc string){
				MapFunc(docid, doc, &wg,bucketsIn)
			}(docid,doc)
		}
		wg.Wait()
	}()
	
	bucketsOut:=make(chan [][]keyValue)
	go func(bucketsIn <-chan []keyValue, bucketsOut chan<- [][]keyValue){
		createBuckets(3, bucketsIn, bucketsOut)
	}(bucketsIn,bucketsOut)

	groups:=make(chan[]map[string][]int)
	go Group(bucketsOut,groups)

	res:=make(chan map[string]int)
	var mu sync.Mutex
	go Collector(ReduceFunc,groups, res, &mu)

	// Top-K filter
	const K = 5
	finalMap := <-res

	keys := make([]string, 0, len(finalMap))
	for k := range finalMap {
		keys = append(keys, k)
	}

	sort.Slice(keys, func(i, j int) bool {
		if finalMap[keys[i]] != finalMap[keys[j]] {
			return finalMap[keys[i]] > finalMap[keys[j]]
		}
		return keys[i] < keys[j]
	})

	if K < len(keys) {
		keys = keys[:K]
	}

	for _, k := range keys {
		fmt.Printf("%s: %d\n", k, finalMap[k])
	}
	
}