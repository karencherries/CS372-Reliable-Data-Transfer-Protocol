from segment import Segment


# #################################################################################################################### #
# RDTLayer                                                                                                             #
#                                                                                                                      #
# Description:                                                                                                         #
# The reliable data transfer (RDT) layer is used as a communication layer to resolve issues over an unreliable         #
# channel.                                                                                                             #
#                                                                                                                      #
#                                                                                                                      #
# Notes:                                                                                                               #
# This file is meant to be changed.                                                                                    #
#                                                                                                                      #
#                                                                                                                      #
# #################################################################################################################### #


class RDTLayer(object):
    # ################################################################################################################ #
    # Class Scope Variables                                                                                            #
    #                                                                                                                  #
    #                                                                                                                  #
    #                                                                                                                  #
    #                                                                                                                  #
    #                                                                                                                  #
    # ################################################################################################################ #
    DATA_LENGTH = 4 # in characters                     # The length of the string data that will be sent per packet...
    FLOW_CONTROL_WIN_SIZE = 15 # in characters          # Receive window size for flow-control
    sendChannel = None
    receiveChannel = None
    dataToSend = ''
    currentIteration = 0                                # Use this for segment 'timeouts'
    # Add items as needed

    # ################################################################################################################ #
    # __init__()                                                                                                       #
    #                                                                                                                  #
    #                                                                                                                  #
    #                                                                                                                  #
    #                                                                                                                  #
    #                                                                                                                  #
    # ################################################################################################################ #
    def __init__(self):
        self.sendChannel = None
        self.receiveChannel = None
        self.dataToSend = ''
        self.currentIteration = 0
        
        # Sender state
        self.base = 0
        self.nextSeqNum = 0
        self.sendBuffer = {}
        
        # Receiver state
        self.expectedSeqNum = 0
        self.receiveBuffer = {}
        self.dataReceived = ''
        
        # setting a threshold for timeouts
        self.countSegmentTimeouts = 0
        self.TIMEOUT_THRESHOLD = 6

    # ################################################################################################################ #
    # setSendChannel()                                                                                                 #
    #                                                                                                                  #
    # Description:                                                                                                     #
    # Called by main to set the unreliable sending lower-layer channel                                                 #
    #                                                                                                                  #
    #                                                                                                                  #
    # ################################################################################################################ #
    def setSendChannel(self, channel):
        self.sendChannel = channel

    # ################################################################################################################ #
    # setReceiveChannel()                                                                                              #
    #                                                                                                                  #
    # Description:                                                                                                     #
    # Called by main to set the unreliable receiving lower-layer channel                                               #
    #                                                                                                                  #
    #                                                                                                                  #
    # ################################################################################################################ #
    def setReceiveChannel(self, channel):
        self.receiveChannel = channel

    # ################################################################################################################ #
    # setDataToSend()                                                                                                  #
    #                                                                                                                  #
    # Description:                                                                                                     #
    # Called by main to set the string data to send                                                                    #
    #                                                                                                                  #
    #                                                                                                                  #
    # ################################################################################################################ #
    def setDataToSend(self,data):
        self.dataToSend = data

    # ################################################################################################################ #
    # getDataReceived()                                                                                                #
    #                                                                                                                  #
    # Description:                                                                                                     #
    # Called by main to get the currently received and buffered string data, in order                                  #
    #                                                                                                                  #
    #                                                                                                                  #
    # ################################################################################################################ #
    def getDataReceived(self):
        # ############################################################################################################ #
        # Identify the data that has been received...
        return self.dataReceived

    # ################################################################################################################ #
    # processData()                                                                                                    #
    #                                                                                                                  #
    # Description:                                                                                                     #
    # "timeslice". Called by main once per iteration                                                                   #
    #                                                                                                                  #
    #                                                                                                                  #
    # ################################################################################################################ #
    def processData(self):
        self.currentIteration += 1
        self.processSend()
        self.processReceiveAndSendRespond()

    # ################################################################################################################ #
    # processSend()                                                                                                    #
    #                                                                                                                  #
    # Description:                                                                                                     #
    # Manages Segment sending tasks                                                                                    #
    #                                                                                                                  #
    #                                                                                                                  #
    # ################################################################################################################ #
    def processSend(self):
        # Check for timeouts and retransmit
        for seqnum in sorted(self.sendBuffer.keys()):
            segment, iteration_sent = self.sendBuffer[seqnum]
            if self.currentIteration - iteration_sent >= self.TIMEOUT_THRESHOLD:
                self.sendBuffer[seqnum] = (segment, self.currentIteration)
                self.sendChannel.send(segment)
                self.countSegmentTimeouts += 1
        
        # Send new segments within flow-control window
        window_end = self.base + RDTLayer.FLOW_CONTROL_WIN_SIZE
        while self.nextSeqNum < window_end and self.nextSeqNum < len(self.dataToSend):
            end_idx = min(self.nextSeqNum + RDTLayer.DATA_LENGTH, len(self.dataToSend))
            data = self.dataToSend[self.nextSeqNum:end_idx]
            
            segmentSend = Segment()
            segmentSend.setData(self.nextSeqNum, data)
            self.sendBuffer[self.nextSeqNum] = (segmentSend, self.currentIteration)
            self.sendChannel.send(segmentSend)
            self.nextSeqNum = end_idx

    # ################################################################################################################ #
    # processReceiveAndSendRespond()                                                                                   #
    #                                                                                                                  #
    # Description:                                                                                                     #
    # Manages Segment receive tasks                                                                                    #
    #                                                                                                                  #
    #                                                                                                                  #
    # ################################################################################################################ #
    def processReceiveAndSendRespond(self):
        listIncomingSegments = self.receiveChannel.receive()
        ack_to_send = None
        
        for segment in listIncomingSegments:
            if segment.acknum != -1:
                # ACK segment
                for s in list(self.sendBuffer.keys()):
                    if s < segment.acknum:
                        del self.sendBuffer[s]
                self.base = max(self.base, segment.acknum)
            
            else:
                # Data segment
                if not segment.checkChecksum():
                    ack_to_send = self.expectedSeqNum
                    continue
                
                if segment.seqnum >= self.expectedSeqNum and segment.seqnum not in self.receiveBuffer:
                    self.receiveBuffer[segment.seqnum] = segment.payload
                
                while self.expectedSeqNum in self.receiveBuffer:
                    data = self.receiveBuffer.pop(self.expectedSeqNum)
                    self.dataReceived += data
                    self.expectedSeqNum += len(data)
                
                ack_to_send = self.expectedSeqNum
        
        if ack_to_send is not None:
            segmentAck = Segment()
            segmentAck.setAck(ack_to_send)
            self.sendChannel.send(segmentAck)
