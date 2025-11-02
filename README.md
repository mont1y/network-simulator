How to compile the code:

cd into the corresponding directory (/PA2_Part1 or /PA2_Part2)
run `javac Project.java`

How to run the code:
cd into the corresponding directory (/PA2_Part1 or /PA2_Part2)
run `java Project`


TESTING DOCUMENTATION:
I conducted extensive tests to verify that the program behaves correctly under various scenarios. I simulated conditions such as data packet loss, corruption, and retransmissions, paying particular attention to the cumulative acknowledgments that advance the sender’s window by more than one. In each test, I observed that when a packet was lost or corrupted, it was later retransmitted and eventually delivered properly, with the cumulative acknowledgment confirming the successful receipt of multiple data segments.

Throughout the process, I varied the simulation parameters and deliberately injected faults to stress the system. Despite the differences in the testing methods and configurations, the overall outcomes consistently aligned with the expected behavior. The program showed reliable performance in handling transmission errors, and all key functions, including the window update mechanism in response to cumulative acknowledgments, operated as intended.

Overall, these tests give me confidence that the program is robust and meets the specified requirements.