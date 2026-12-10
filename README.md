# p6-4760
<br>Name: Elisa Reyes
<br>Date: 12/06/26
<br>Environment: vi, visual studio code
<br>How to compile the project: Type 'make'
<br>Type 'make clean' to do a clean
<br> Example of how to run the project: ./oss -n 2 -s 1 -t 2 -i 0.3 -f log.txt
<br>Generative AI used: chatgpt (codex)
<br>Prompts: Using my code and pesudocode, implement the Least Recently Used (LRU) page replacement algorithm. When a page-fault occurs, swap in that page. If there are no empty frames, the algorithm will select the frame that was least recently used and replace it. Keep "time stamps" of when a page was last used. Each frame should also have an additional dirty bit, which is set on writing to the frame. This is necessary to consider dirty bit optimization when determining how much time is taken when we have to swap a page out. The dirty bit is set everytime a page in that frame is written to, but is initially set to 0 when a page gets put in the frame.
<br> Summary: The generated code looked like it produced a working algoritm during testing.