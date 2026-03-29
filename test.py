from chan import Chan, go
import time
ch = Chan(5)
for i in range(5): ch.send(i)
assert ch.recv() == 0
assert len(ch) == 4
ch2 = Chan(10)
def prod():
    for i in range(3): ch2.send(i)
    ch2.close()
go(prod)
time.sleep(0.1)
vals = list(ch2)
assert vals == [0, 1, 2]
print("Channel tests passed")