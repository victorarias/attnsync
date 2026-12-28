# A test that was wrong about a lost file

CI on c0f6b2f43 was red for a file that was not lost. A person renamed a folder by case alone in the moment in which the engine held a file of it. The engine left the file as a conflict copy in the next folder above, as it does for any folder that goes, and all machines had it. The judge of the simulation took the folder for still there. It knows better now, and the seed is in the corpus. The engine is unchanged.

New in settle's tests: a conflict copy stands beside its file, and only if that folder went, one folder higher. No test failed for that before.
